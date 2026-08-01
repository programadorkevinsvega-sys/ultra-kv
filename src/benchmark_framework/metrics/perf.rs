use std::io;
use std::os::fd::{AsRawFd, RawFd};
use std::os::unix::net::UnixStream as StdUnixStream;
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;
use tokio::process::{Child, Command};
use tokio::time::timeout;

use crate::benchmark_framework::model::{
    CpuEfficiencyStats, HardwareCounterMode, HardwareCounterStatus, SystemStats,
};

const CONTROL_TIMEOUT: Duration = Duration::from_secs(3);
const PORTABLE_EVENTS: [&str; 8] = [
    "cycles",
    "instructions",
    "branches",
    "branch-misses",
    "L1-dcache-loads",
    "L1-dcache-load-misses",
    "LLC-loads",
    "LLC-load-misses",
];

pub struct PerfStatMonitor {
    mode: HardwareCounterMode,
    state: MonitorState,
    l2_references_event: Option<String>,
    l2_misses_event: Option<String>,
}

enum MonitorState {
    Disabled,
    Unavailable(String),
    Ready(Box<PerfStatSession>),
}

struct PerfStatSession {
    child: Option<Child>,
    control: UnixStream,
    acknowledgement: UnixStream,
    enabled: bool,
}

#[derive(Default)]
struct ParsedCounters {
    cycles: Option<u64>,
    instructions: Option<u64>,
    branches: Option<u64>,
    branch_misses: Option<u64>,
    l1d_references: Option<u64>,
    l1d_misses: Option<u64>,
    l2_references: Option<u64>,
    l2_misses: Option<u64>,
    llc_references: Option<u64>,
    llc_misses: Option<u64>,
    minimum_running_percent: Option<f64>,
}

impl PerfStatMonitor {
    pub fn start(
        mode: HardwareCounterMode,
        target_pid: Option<u32>,
        l2_references_event: Option<&str>,
        l2_misses_event: Option<&str>,
    ) -> Result<Self> {
        let l2_references_event = l2_references_event.map(str::to_string);
        let l2_misses_event = l2_misses_event.map(str::to_string);
        if matches!(mode, HardwareCounterMode::Off) {
            return Ok(Self {
                mode,
                state: MonitorState::Disabled,
                l2_references_event,
                l2_misses_event,
            });
        }

        let Some(target_pid) = target_pid else {
            return Self::unavailable_or_error(
                mode,
                "target PID is unavailable",
                l2_references_event,
                l2_misses_event,
            );
        };
        let events = perf_events(l2_references_event.as_deref(), l2_misses_event.as_deref());
        match PerfStatSession::spawn(target_pid, events.as_slice()) {
            Ok(session) => Ok(Self {
                mode,
                state: MonitorState::Ready(Box::new(session)),
                l2_references_event,
                l2_misses_event,
            }),
            Err(error) => Self::unavailable_or_error(
                mode,
                format!("cannot start perf for PID {target_pid}: {error:#}"),
                l2_references_event,
                l2_misses_event,
            ),
        }
    }

    fn unavailable_or_error(
        mode: HardwareCounterMode,
        reason: impl Into<String>,
        l2_references_event: Option<String>,
        l2_misses_event: Option<String>,
    ) -> Result<Self> {
        let reason = reason.into();
        if mode.is_required() {
            bail!("required hardware counters unavailable: {reason}");
        }
        Ok(Self {
            mode,
            state: MonitorState::Unavailable(reason),
            l2_references_event,
            l2_misses_event,
        })
    }

    pub async fn enable(&mut self) -> Result<()> {
        let result = match &mut self.state {
            MonitorState::Ready(session) => session.control("enable").await,
            MonitorState::Disabled | MonitorState::Unavailable(_) => return Ok(()),
        };
        if let Err(error) = result {
            self.transition_to_unavailable(format!("perf enable failed: {error:#}"))
                .await?;
        }
        Ok(())
    }

    pub async fn disable(&mut self) -> Result<()> {
        let result = match &mut self.state {
            MonitorState::Ready(session) if session.enabled => session.control("disable").await,
            MonitorState::Ready(_) | MonitorState::Disabled | MonitorState::Unavailable(_) => {
                return Ok(());
            }
        };
        if let Err(error) = result {
            self.transition_to_unavailable(format!("perf disable failed: {error:#}"))
                .await?;
        }
        Ok(())
    }

    async fn transition_to_unavailable(&mut self, reason: String) -> Result<()> {
        let previous = std::mem::replace(&mut self.state, MonitorState::Unavailable(reason));
        let diagnostic = match previous {
            MonitorState::Ready(session) => (*session).stop().await.unwrap_or_default(),
            MonitorState::Disabled | MonitorState::Unavailable(_) => String::new(),
        };
        if let MonitorState::Unavailable(reason) = &mut self.state {
            append_diagnostic(reason, diagnostic.as_str());
            if self.mode.is_required() {
                bail!("required hardware counters unavailable: {reason}");
            }
        }
        Ok(())
    }

    pub async fn finish(
        mut self,
        successful_operations: u64,
        system: &SystemStats,
    ) -> Result<CpuEfficiencyStats> {
        self.disable().await?;
        let mut stats = match self.state {
            MonitorState::Disabled => CpuEfficiencyStats::default(),
            MonitorState::Unavailable(reason) => CpuEfficiencyStats {
                hardware_counter_status: HardwareCounterStatus::Unavailable,
                hardware_counter_reason: reason,
                ..CpuEfficiencyStats::default()
            },
            MonitorState::Ready(session) => {
                let output = (*session).stop().await?;
                counters_from_perf_output(
                    output.as_str(),
                    successful_operations,
                    self.l2_references_event.as_deref(),
                    self.l2_misses_event.as_deref(),
                )
            }
        };
        add_scheduler_efficiency(&mut stats, successful_operations, system);
        if self.mode.is_required()
            && !matches!(
                stats.hardware_counter_status,
                HardwareCounterStatus::Available
            )
        {
            bail!(
                "required hardware counters are not complete: {}",
                stats.hardware_counter_reason
            );
        }
        Ok(stats)
    }
}

impl PerfStatSession {
    fn spawn(target_pid: u32, events: &[String]) -> Result<Self> {
        Self::spawn_with_program(Path::new("perf"), target_pid, events)
    }

    fn spawn_with_program(program: &Path, target_pid: u32, events: &[String]) -> Result<Self> {
        let (control, child_control) = StdUnixStream::pair().context("create perf control pair")?;
        let (acknowledgement, child_acknowledgement) =
            StdUnixStream::pair().context("create perf acknowledgement pair")?;
        clear_close_on_exec(child_control.as_raw_fd()).context("expose perf control descriptor")?;
        clear_close_on_exec(child_acknowledgement.as_raw_fd())
            .context("expose perf acknowledgement descriptor")?;
        control
            .set_nonblocking(true)
            .context("configure perf control stream")?;
        acknowledgement
            .set_nonblocking(true)
            .context("configure perf acknowledgement stream")?;

        let control_spec = format!(
            "fd:{},{}",
            child_control.as_raw_fd(),
            child_acknowledgement.as_raw_fd()
        );
        let mut command = Command::new(program);
        command
            .arg("stat")
            .arg("--no-big-num")
            .arg("--field-separator")
            .arg(";")
            .arg("--delay=-1")
            .arg(format!("--control={control_spec}"))
            .arg("--pid")
            .arg(target_pid.to_string())
            .env("LC_ALL", "C")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        for event in events {
            command.arg("--event").arg(event);
        }
        let child = command.spawn().context("spawn perf stat")?;
        drop(child_control);
        drop(child_acknowledgement);

        Ok(Self {
            child: Some(child),
            control: UnixStream::from_std(control).context("adopt perf control stream")?,
            acknowledgement: UnixStream::from_std(acknowledgement)
                .context("adopt perf acknowledgement stream")?,
            enabled: false,
        })
    }

    async fn control(&mut self, action: &str) -> Result<()> {
        let command = format!("{action}\n");
        timeout(CONTROL_TIMEOUT, self.control.write_all(command.as_bytes()))
            .await
            .context("perf control write timed out")?
            .context("write perf control command")?;
        let mut acknowledgement = Vec::with_capacity(8);
        timeout(
            CONTROL_TIMEOUT,
            self.acknowledgement.read_buf(&mut acknowledgement),
        )
        .await
        .context("perf acknowledgement timed out")?
        .context("read perf acknowledgement")?;
        if acknowledgement.as_slice() != b"ack\n" {
            bail!(
                "unexpected perf acknowledgement `{}`",
                String::from_utf8_lossy(acknowledgement.as_slice()).trim()
            );
        }
        self.enabled = action == "enable";
        Ok(())
    }

    async fn stop(mut self) -> Result<String> {
        if let Some(child) = &mut self.child
            && let Some(pid) = child.id()
        {
            // SAFETY: `pid` is the live child returned by Tokio. SIGINT asks perf to
            // flush its counters; no memory is shared across this FFI boundary.
            let result = unsafe { libc::kill(pid as libc::pid_t, libc::SIGINT) };
            if result != 0 {
                let error = io::Error::last_os_error();
                if error.raw_os_error() != Some(libc::ESRCH) {
                    return Err(error).context("signal perf stat");
                }
            }
        }
        let child = self.child.take().context("perf child is unavailable")?;
        let output = child
            .wait_with_output()
            .await
            .context("wait for perf stat")?;
        Ok(String::from_utf8_lossy(output.stderr.as_slice()).into_owned())
    }
}

impl Drop for PerfStatSession {
    fn drop(&mut self) {
        if let Some(child) = &mut self.child {
            let _ = child.start_kill();
        }
    }
}

fn clear_close_on_exec(fd: RawFd) -> Result<()> {
    // SAFETY: `fd` belongs to a live UnixStream. fcntl only reads and updates
    // descriptor flags so perf can inherit the two explicitly selected channels.
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFD) };
    if flags < 0 {
        return Err(io::Error::last_os_error()).context("read descriptor flags");
    }
    // SAFETY: the descriptor remains owned by the UnixStream and is valid here.
    if unsafe { libc::fcntl(fd, libc::F_SETFD, flags & !libc::FD_CLOEXEC) } < 0 {
        return Err(io::Error::last_os_error()).context("write descriptor flags");
    }
    Ok(())
}

fn perf_events(l2_references_event: Option<&str>, l2_misses_event: Option<&str>) -> Vec<String> {
    let mut events = PORTABLE_EVENTS
        .into_iter()
        .map(str::to_string)
        .collect::<Vec<String>>();
    if let (Some(references), Some(misses)) = (l2_references_event, l2_misses_event) {
        events.push(references.to_string());
        events.push(misses.to_string());
    }
    events
}

fn counters_from_perf_output(
    output: &str,
    successful_operations: u64,
    l2_references_event: Option<&str>,
    l2_misses_event: Option<&str>,
) -> CpuEfficiencyStats {
    let parsed = parse_perf_stat(output, l2_references_event, l2_misses_event);
    let portable_complete = [
        parsed.cycles,
        parsed.instructions,
        parsed.branches,
        parsed.branch_misses,
        parsed.l1d_references,
        parsed.l1d_misses,
        parsed.llc_references,
        parsed.llc_misses,
    ]
    .iter()
    .all(Option::is_some);
    let l2_complete = parsed.l2_references.is_some() && parsed.l2_misses.is_some();
    let any_counter = parsed.cycles.is_some()
        || parsed.instructions.is_some()
        || parsed.branches.is_some()
        || parsed.l1d_references.is_some()
        || parsed.llc_references.is_some();
    let status = if portable_complete && l2_complete {
        HardwareCounterStatus::Available
    } else if any_counter {
        HardwareCounterStatus::Partial
    } else {
        HardwareCounterStatus::Unavailable
    };
    let reason = match status {
        HardwareCounterStatus::Available => String::new(),
        HardwareCounterStatus::Partial if l2_references_event.is_none() => {
            String::from("portable counters available; L2 PMU events are not configured")
        }
        HardwareCounterStatus::Partial => {
            String::from("one or more requested perf counters are unsupported or were not counted")
        }
        HardwareCounterStatus::Unavailable => compact_diagnostic(output),
        HardwareCounterStatus::Disabled => String::new(),
    };

    CpuEfficiencyStats {
        hardware_counter_status: status,
        hardware_counter_reason: reason,
        cycles: parsed.cycles,
        instructions: parsed.instructions,
        branches: parsed.branches,
        branch_misses: parsed.branch_misses,
        l1d_references: parsed.l1d_references,
        l1d_misses: parsed.l1d_misses,
        l2_references: parsed.l2_references,
        l2_misses: parsed.l2_misses,
        llc_references: parsed.llc_references,
        llc_misses: parsed.llc_misses,
        minimum_running_percent: parsed.minimum_running_percent,
        cycles_per_operation: ratio(parsed.cycles, Some(successful_operations)),
        instructions_per_operation: ratio(parsed.instructions, Some(successful_operations)),
        instructions_per_cycle: ratio(parsed.instructions, parsed.cycles),
        branch_miss_percent: percentage(parsed.branch_misses, parsed.branches),
        l1d_miss_percent: percentage(parsed.l1d_misses, parsed.l1d_references),
        l2_miss_percent: percentage(parsed.l2_misses, parsed.l2_references),
        llc_miss_percent: percentage(parsed.llc_misses, parsed.llc_references),
        ..CpuEfficiencyStats::default()
    }
}

fn parse_perf_stat(
    output: &str,
    l2_references_event: Option<&str>,
    l2_misses_event: Option<&str>,
) -> ParsedCounters {
    let mut parsed = ParsedCounters::default();
    for line in output.lines() {
        let fields = line.split(';').map(str::trim).collect::<Vec<&str>>();
        if fields.len() < 3 {
            continue;
        }
        let Some(value) = parse_counter(fields[0]) else {
            continue;
        };
        let event = normalized_event(fields[2]);
        let destination = if event_matches(event, "cycles") || event_matches(event, "cpu-cycles") {
            Some(&mut parsed.cycles)
        } else if event_matches(event, "instructions") {
            Some(&mut parsed.instructions)
        } else if event_matches(event, "branches") {
            Some(&mut parsed.branches)
        } else if event_matches(event, "branch-misses") {
            Some(&mut parsed.branch_misses)
        } else if event_matches(event, "l1-dcache-loads") {
            Some(&mut parsed.l1d_references)
        } else if event_matches(event, "l1-dcache-load-misses") {
            Some(&mut parsed.l1d_misses)
        } else if l2_references_event
            .is_some_and(|expected| event_matches(event, normalized_event(expected)))
        {
            Some(&mut parsed.l2_references)
        } else if l2_misses_event
            .is_some_and(|expected| event_matches(event, normalized_event(expected)))
        {
            Some(&mut parsed.l2_misses)
        } else if event_matches(event, "llc-loads") {
            Some(&mut parsed.llc_references)
        } else if event_matches(event, "llc-load-misses") {
            Some(&mut parsed.llc_misses)
        } else {
            None
        };
        if let Some(destination) = destination {
            *destination = Some(destination.unwrap_or(0).saturating_add(value));
            if let Some(running_percent) = fields.get(4).and_then(|field| parse_percentage(field)) {
                parsed.minimum_running_percent = Some(
                    parsed
                        .minimum_running_percent
                        .map_or(running_percent, |current| current.min(running_percent)),
                );
            }
        }
    }
    parsed
}

fn normalized_event(event: &str) -> &str {
    event.trim().trim_end_matches(":u").trim_end_matches(":k")
}

fn event_matches(actual: &str, expected: &str) -> bool {
    let actual = actual.trim_matches('/');
    actual.eq_ignore_ascii_case(expected)
        || actual
            .rsplit('/')
            .next()
            .is_some_and(|suffix| suffix.eq_ignore_ascii_case(expected))
}

fn parse_counter(raw: &str) -> Option<u64> {
    let normalized = raw.trim().replace(',', "");
    if normalized.is_empty() || normalized.starts_with('<') {
        return None;
    }
    normalized.parse::<u64>().ok().or_else(|| {
        normalized
            .parse::<f64>()
            .ok()
            .map(|value| value.round() as u64)
    })
}

fn parse_percentage(raw: &str) -> Option<f64> {
    raw.trim().trim_end_matches('%').parse::<f64>().ok()
}

fn ratio(numerator: Option<u64>, denominator: Option<u64>) -> Option<f64> {
    match (numerator, denominator) {
        (Some(numerator), Some(denominator)) if denominator > 0 => {
            Some(numerator as f64 / denominator as f64)
        }
        _ => None,
    }
}

fn percentage(numerator: Option<u64>, denominator: Option<u64>) -> Option<f64> {
    ratio(numerator, denominator).map(|value| value * 100.0)
}

fn add_scheduler_efficiency(
    stats: &mut CpuEfficiencyStats,
    successful_operations: u64,
    system: &SystemStats,
) {
    stats.context_switches_per_million_operations = if successful_operations == 0 {
        0.0
    } else {
        system.context_switches as f64 * 1_000_000.0 / successful_operations as f64
    };
    let process_cpu = system.user_cpu_core_equivalents + system.system_cpu_core_equivalents;
    if process_cpu > f64::EPSILON {
        stats.user_cpu_time_percent = system.user_cpu_core_equivalents * 100.0 / process_cpu;
        stats.kernel_cpu_time_percent = system.system_cpu_core_equivalents * 100.0 / process_cpu;
    }
}

fn append_diagnostic(reason: &mut String, diagnostic: &str) {
    let diagnostic = compact_diagnostic(diagnostic);
    if !diagnostic.is_empty() {
        reason.push_str("; ");
        reason.push_str(diagnostic.as_str());
    }
}

fn compact_diagnostic(output: &str) -> String {
    let compact = output
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .take(4)
        .collect::<Vec<&str>>()
        .join(" | ");
    compact.chars().take(512).collect()
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]

    use std::fs;
    use std::os::unix::fs::PermissionsExt;

    use super::{
        PerfStatSession, add_scheduler_efficiency, counters_from_perf_output, parse_perf_stat,
        perf_events,
    };
    use crate::benchmark_framework::model::{
        CpuEfficiencyStats, HardwareCounterMode, HardwareCounterStatus, SystemStats,
    };

    const COMPLETE_OUTPUT: &str = "\
1000000;;cycles;1000000000;100.00\n\
2000000;;instructions;1000000000;99.50\n\
100000;;branches;1000000000;99.00\n\
1000;;branch-misses;1000000000;98.50\n\
50000;;L1-dcache-loads;1000000000;98.00\n\
500;;L1-dcache-load-misses;1000000000;97.50\n\
20000;;l2_rqsts.references;1000000000;97.00\n\
400;;l2_rqsts.miss;1000000000;96.50\n\
10000;;LLC-loads;1000000000;96.00\n\
100;;LLC-load-misses;1000000000;95.50\n";

    #[test]
    fn complete_perf_output_produces_raw_and_derived_efficiency() {
        let stats = counters_from_perf_output(
            COMPLETE_OUTPUT,
            10_000,
            Some("l2_rqsts.references"),
            Some("l2_rqsts.miss"),
        );

        assert_eq!(
            stats.hardware_counter_status,
            HardwareCounterStatus::Available
        );
        assert_eq!(stats.cycles, Some(1_000_000));
        assert_eq!(stats.instructions, Some(2_000_000));
        assert_eq!(stats.cycles_per_operation, Some(100.0));
        assert_eq!(stats.instructions_per_operation, Some(200.0));
        assert_eq!(stats.instructions_per_cycle, Some(2.0));
        assert_eq!(stats.branch_miss_percent, Some(1.0));
        assert_eq!(stats.l1d_miss_percent, Some(1.0));
        assert_eq!(stats.l2_miss_percent, Some(2.0));
        assert_eq!(stats.llc_miss_percent, Some(1.0));
        assert_eq!(stats.minimum_running_percent, Some(95.5));
    }

    #[test]
    fn portable_output_without_l2_is_partial_and_zero_denominators_are_absent() {
        let stats = counters_from_perf_output(
            "0;;cycles;1;100.00\n0;;instructions;1;100.00\n",
            0,
            None,
            None,
        );

        assert_eq!(
            stats.hardware_counter_status,
            HardwareCounterStatus::Partial
        );
        assert_eq!(stats.cycles_per_operation, None);
        assert_eq!(stats.instructions_per_cycle, None);
        assert!(stats.hardware_counter_reason.contains("L2"));
    }

    #[test]
    fn parser_ignores_diagnostics_unsupported_values_and_unknown_events() {
        let parsed = parse_perf_stat(
            "permission denied\n<not counted>;;cycles;0;0.00\n7;;unknown;1;100.00\n",
            None,
            None,
        );

        assert_eq!(parsed.cycles, None);
        assert_eq!(parsed.instructions, None);
    }

    #[test]
    fn scheduler_efficiency_uses_successful_operations_and_cpu_time_domain() {
        let mut stats = CpuEfficiencyStats::default();
        add_scheduler_efficiency(
            &mut stats,
            2_000_000,
            &SystemStats {
                user_cpu_core_equivalents: 3.0,
                system_cpu_core_equivalents: 1.0,
                context_switches: 20,
                ..SystemStats::default()
            },
        );

        assert_eq!(stats.context_switches_per_million_operations, 10.0);
        assert_eq!(stats.user_cpu_time_percent, 75.0);
        assert_eq!(stats.kernel_cpu_time_percent, 25.0);
    }

    #[test]
    fn event_plan_adds_l2_only_as_a_complete_pair() {
        assert_eq!(perf_events(None, None).len(), 8);
        let events = perf_events(Some("l2.refs"), Some("l2.misses"));
        assert_eq!(events.len(), 10);
        assert_eq!(events[8], "l2.refs");
        assert_eq!(events[9], "l2.misses");
    }

    #[tokio::test]
    async fn disabled_and_missing_pid_modes_are_typed_without_starting_perf() {
        let disabled = super::PerfStatMonitor::start(HardwareCounterMode::Off, None, None, None)
            .expect("disabled monitor");
        let disabled = disabled
            .finish(1, &SystemStats::default())
            .await
            .expect("disabled result");
        assert_eq!(
            disabled.hardware_counter_status,
            HardwareCounterStatus::Disabled
        );

        let automatic = super::PerfStatMonitor::start(
            HardwareCounterMode::Auto,
            None,
            Some("l2.refs"),
            Some("l2.misses"),
        )
        .expect("automatic monitor");
        let automatic = automatic
            .finish(1, &SystemStats::default())
            .await
            .expect("automatic result");
        assert_eq!(
            automatic.hardware_counter_status,
            HardwareCounterStatus::Unavailable
        );
        assert!(automatic.hardware_counter_reason.contains("PID"));

        assert!(
            super::PerfStatMonitor::start(
                HardwareCounterMode::Required,
                None,
                Some("l2.refs"),
                Some("l2.misses"),
            )
            .is_err()
        );
    }

    #[tokio::test]
    async fn controlled_session_inherits_descriptors_and_bounds_counter_window() {
        let temp = tempfile::tempdir().expect("perf fixture directory");
        let fixture = temp.path().join("perf-fixture");
        fs::write(
            &fixture,
            format!(
                "#!/usr/bin/env bash\n\
                 control=\n\
                 for argument in \"$@\"; do\n\
                   case \"$argument\" in\n\
                     --control=fd:*) control=${{argument#--control=fd:}} ;;\n\
                   esac\n\
                 done\n\
                 control_fd=${{control%,*}}\n\
                 ack_fd=${{control#*,}}\n\
                 while IFS= read -r action <&$control_fd; do\n\
                   if [ \"$action\" = disable ]; then\n\
                     printf '{}' >&2\n\
                   fi\n\
                   printf 'ack\\n' >&$ack_fd\n\
                   [ \"$action\" = disable ] && exit 0\n\
                 done\n\
                 exit 1\n",
                COMPLETE_OUTPUT.replace('\n', "\\n")
            ),
        )
        .expect("write perf fixture");
        let mut permissions = fs::metadata(&fixture)
            .expect("perf fixture metadata")
            .permissions();
        permissions.set_mode(0o700);
        fs::set_permissions(&fixture, permissions).expect("make perf fixture executable");

        let events = perf_events(Some("l2_rqsts.references"), Some("l2_rqsts.miss"));
        let mut session =
            PerfStatSession::spawn_with_program(&fixture, std::process::id(), events.as_slice())
                .expect("spawn controlled perf fixture");
        session.control("enable").await.expect("enable counters");
        session.control("disable").await.expect("disable counters");
        let output = session.stop().await.expect("stop perf fixture");
        let stats = counters_from_perf_output(
            output.as_str(),
            10_000,
            Some("l2_rqsts.references"),
            Some("l2_rqsts.miss"),
        );
        assert_eq!(
            stats.hardware_counter_status,
            HardwareCounterStatus::Available,
            "captured fixture output:\n{output}"
        );
        assert_eq!(stats.instructions_per_cycle, Some(2.0));
    }

    #[test]
    fn pmu_wrapped_event_names_are_recognized() {
        let parsed = parse_perf_stat(
            "42;;cpu_core/cycles/;10;100.00\n7;;cpu_core/l2.refs/;10;100.00\n",
            Some("l2.refs"),
            Some("l2.misses"),
        );
        assert_eq!(parsed.cycles, Some(42));
        assert_eq!(parsed.l2_references, Some(7));
    }
}
