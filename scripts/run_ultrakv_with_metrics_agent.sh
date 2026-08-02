#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SERVER_BIN="$ROOT_DIR/target/release/ultra-kv"
AGENT_BIN="$ROOT_DIR/target/release/benchmark_metrics_agent"
DRY_RUN=false
SERVER_PID=""
AGENT_PID=""

usage() {
  cat <<'USAGE'
run_ultrakv_with_metrics_agent.sh [--dry-run]

Starts the HOT server and benchmark metrics agent together. The launcher
automatically reserves one CPU scheduling unit for the agent, constrains
UltraKV to every other usable CPU, supplies the live server PID to the agent,
and stops both processes together. On bare metal or topology-aware VMs the
unit is a complete physical core including SMT siblings. When a hypervisor does
not expose physical topology, the unit is one online vCPU.

  --dry-run  Print the selected CPU layout without starting either process.

The metrics-agent token, bind address, disk device, connection limit, and
session timeout are loaded from the repository .env. CPU selection follows
ULTRA_KV_BENCH_METRICS_AGENT_CPUSET=auto|<single-cpu>. `none` is rejected
because this launcher guarantees CPU isolation.
USAGE
}

die() {
  printf 'Error: %s\n' "$*" >&2
  exit 2
}

dotenv_value() {
  local key="$1"
  local env_file="$ROOT_DIR/.env"
  local value
  [[ -f "$env_file" ]] || return 0
  value="$(awk -v key="$key" '
    $0 !~ /^[[:space:]]*#/ {
      separator = index($0, "=")
      if (separator > 0) {
        name = substr($0, 1, separator - 1)
        gsub(/^[[:space:]]+|[[:space:]]+$/, "", name)
        if (name == key) {
          result = substr($0, separator + 1)
        }
      }
    }
    END { print result }
  ' "$env_file")"
  value="${value#\"}"
  value="${value%\"}"
  value="${value#\'}"
  value="${value%\'}"
  printf '%s\n' "$value"
}

expand_cpuset() {
  local specification="$1"
  local component start end cpu
  IFS=',' read -ra components <<<"$specification"
  for component in "${components[@]}"; do
    if [[ "$component" == *-* ]]; then
      start="${component%-*}"
      end="${component#*-}"
      [[ "$start" =~ ^[0-9]+$ && "$end" =~ ^[0-9]+$ && "$start" -le "$end" ]] ||
        die "invalid CPU range: $component"
      for ((cpu = start; cpu <= end; cpu++)); do
        printf '%s\n' "$cpu"
      done
    else
      [[ "$component" =~ ^[0-9]+$ ]] || die "invalid CPU identifier: $component"
      printf '%s\n' "$component"
    fi
  done
}

join_cpus() {
  local joined="" cpu
  for cpu in "$@"; do
    if [[ -n "$joined" ]]; then
      joined+=","
    fi
    joined+="$cpu"
  done
  printf '%s\n' "$joined"
}

snapshot_cpu_times() {
  local totals_name="$1"
  local idles_name="$2"
  local -n totals_ref="$totals_name"
  local -n idles_ref="$idles_name"
  local label user nice system idle iowait irq softirq steal guest guest_nice cpu total

  while read -r label user nice system idle iowait irq softirq steal guest guest_nice _; do
    [[ "$label" =~ ^cpu[0-9]+$ ]] || continue
    cpu="${label#cpu}"
    user="${user:-0}"
    nice="${nice:-0}"
    system="${system:-0}"
    idle="${idle:-0}"
    iowait="${iowait:-0}"
    irq="${irq:-0}"
    softirq="${softirq:-0}"
    steal="${steal:-0}"
    guest="${guest:-0}"
    guest_nice="${guest_nice:-0}"
    total=$((user + nice + system + idle + iowait + irq + softirq + steal + guest + guest_nice))
    totals_ref["$cpu"]="$total"
    idles_ref["$cpu"]=$((idle + iowait))
  done </proc/stat
}

select_least_loaded_group() {
  local -n groups_ref="$1"
  local -A total_before=() idle_before=() total_after=() idle_after=()
  local group cpu start_total end_total start_idle end_idle
  local group_total group_idle group_busy
  local best_group="" best_total=1 best_busy=0 left_score right_score

  snapshot_cpu_times total_before idle_before
  sleep 0.1
  snapshot_cpu_times total_after idle_after

  for group in "${groups_ref[@]}"; do
    group_total=0
    group_idle=0
    IFS=',' read -ra group_cpus <<<"$group"
    for cpu in "${group_cpus[@]}"; do
      start_total="${total_before[$cpu]:-}"
      end_total="${total_after[$cpu]:-}"
      start_idle="${idle_before[$cpu]:-}"
      end_idle="${idle_after[$cpu]:-}"
      [[ -n "$start_total" && -n "$end_total" && -n "$start_idle" && -n "$end_idle" ]] ||
        die "CPU $cpu is missing from /proc/stat"
      group_total=$((group_total + end_total - start_total))
      group_idle=$((group_idle + end_idle - start_idle))
    done
    ((group_total > 0)) || group_total=1
    ((group_idle <= group_total)) || group_idle="$group_total"
    group_busy=$((group_total - group_idle))
    if [[ -z "$best_group" ]]; then
      best_group="$group"
      best_total="$group_total"
      best_busy="$group_busy"
      continue
    fi
    left_score=$((group_busy * best_total))
    right_score=$((best_busy * group_total))
    if ((left_score < right_score)); then
      best_group="$group"
      best_total="$group_total"
      best_busy="$group_busy"
    fi
  done

  [[ -n "$best_group" ]] || die "no CPU isolation group is available"
  printf '%s\n' "$best_group"
}

cleanup() {
  local pid
  trap - EXIT INT TERM
  for pid in "$AGENT_PID" "$SERVER_PID"; do
    if [[ "$pid" =~ ^[1-9][0-9]*$ ]] && kill -0 "$pid" 2>/dev/null; then
      kill -TERM "$pid" 2>/dev/null || true
    fi
  done
  for pid in "$AGENT_PID" "$SERVER_PID"; do
    if [[ "$pid" =~ ^[1-9][0-9]*$ ]]; then
      wait "$pid" 2>/dev/null || true
    fi
  done
}

case "${1:-}" in
  "") ;;
  --dry-run) DRY_RUN=true ;;
  --help|-h)
    usage
    exit 0
    ;;
  *)
    usage >&2
    die "unknown argument: $1"
    ;;
esac

cd "$ROOT_DIR"

for command in taskset sort; do
  command -v "$command" >/dev/null 2>&1 || die "required command is unavailable: $command"
done

allowed_spec="$(awk '/^Cpus_allowed_list:/{print $2}' /proc/self/status)"
[[ -n "$allowed_spec" ]] || die "could not read the launcher CPU affinity"
mapfile -t allowed_cpus < <(expand_cpuset "$allowed_spec" | sort -n -u)

declare -A active_map=() usable_map=() seen_groups=()
mapfile -t active_cpus < <(
  awk '$1 ~ /^cpu[0-9]+$/ { sub(/^cpu/, "", $1); print $1 }' /proc/stat | sort -n -u
)
((${#active_cpus[@]} > 0)) || die "no online CPUs were found in /proc/stat"
for cpu in "${active_cpus[@]}"; do
  active_map["$cpu"]=1
done

usable_cpus=()
for cpu in "${allowed_cpus[@]}"; do
  if [[ -n "${active_map[$cpu]:-}" ]]; then
    usable_map["$cpu"]=1
    usable_cpus+=("$cpu")
  fi
done
((${#usable_cpus[@]} >= 2)) ||
  die "at least two allowed online CPUs are required for isolated server and agent execution"

topology_mode="physical"
declare -A sibling_groups=()
for cpu in "${usable_cpus[@]}"; do
  topology_file="/sys/devices/system/cpu/cpu${cpu}/topology/thread_siblings_list"
  if [[ ! -r "$topology_file" ]]; then
    topology_mode="logical-vcpu"
    break
  fi
  sibling_spec="$(<"$topology_file")"
  if ! expanded_siblings="$(expand_cpuset "$sibling_spec" 2>/dev/null)"; then
    topology_mode="logical-vcpu"
    break
  fi
  mapfile -t all_siblings < <(printf '%s\n' "$expanded_siblings" | sort -n -u)
  group_cpus=()
  for sibling in "${all_siblings[@]}"; do
    if [[ -n "${active_map[$sibling]:-}" ]]; then
      group_cpus+=("$sibling")
    fi
  done
  group="$(join_cpus "${group_cpus[@]}")"
  if [[ -z "$group" || ",${group}," != *",${cpu},"* ]]; then
    topology_mode="logical-vcpu"
    break
  fi
  sibling_groups["$cpu"]="$group"
done

isolation_groups=()
if [[ "$topology_mode" == "physical" ]]; then
  for cpu in "${usable_cpus[@]}"; do
    group="${sibling_groups[$cpu]}"
    IFS=',' read -ra group_cpus <<<"$group"
    complete_group=true
    for sibling in "${group_cpus[@]}"; do
      if [[ -z "${usable_map[$sibling]:-}" ]]; then
        complete_group=false
        break
      fi
    done
    [[ "$complete_group" == true ]] || continue
    if [[ -z "${seen_groups[$group]:-}" ]]; then
      seen_groups["$group"]=1
      isolation_groups+=("$group")
    fi
  done
else
  for cpu in "${usable_cpus[@]}"; do
    isolation_groups+=("$cpu")
  done
fi

if ((${#isolation_groups[@]} < 2)); then
  if [[ "$topology_mode" == "physical" ]]; then
    die "at least two complete physical cores must be available inside the allowed online CPU set"
  fi
  die "at least two online vCPUs are required for isolated server and agent execution"
fi

agent_policy="${ULTRA_KV_BENCH_METRICS_AGENT_CPUSET:-}"
if [[ -z "$agent_policy" ]]; then
  agent_policy="$(dotenv_value ULTRA_KV_BENCH_METRICS_AGENT_CPUSET)"
fi
agent_policy="${agent_policy:-auto}"
case "${agent_policy,,}" in
  auto)
    reserved_group="$(select_least_loaded_group isolation_groups)"
    ;;
  none)
    die "ULTRA_KV_BENCH_METRICS_AGENT_CPUSET=none disables isolation; use auto or one CPU"
    ;;
  *)
    mapfile -t requested_cpus < <(expand_cpuset "$agent_policy" | sort -n -u)
    ((${#requested_cpus[@]} == 1)) || die "metrics-agent cpuset must contain exactly one CPU"
    requested_cpu="${requested_cpus[0]}"
    reserved_group=""
    for group in "${isolation_groups[@]}"; do
      IFS=',' read -ra group_cpus <<<"$group"
      for cpu in "${group_cpus[@]}"; do
        if [[ "$cpu" == "$requested_cpu" ]]; then
          reserved_group="$group"
          break 2
        fi
      done
    done
    [[ -n "$reserved_group" ]] ||
      die "requested agent CPU $requested_cpu is not part of an available CPU isolation group"
    ;;
esac

declare -A reserved_map=()
IFS=',' read -ra reserved_cpus <<<"$reserved_group"
for cpu in "${reserved_cpus[@]}"; do
  reserved_map["$cpu"]=1
done
engine_cpus=()
for cpu in "${usable_cpus[@]}"; do
  if [[ -z "${reserved_map[$cpu]:-}" ]]; then
    engine_cpus+=("$cpu")
  fi
done
((${#engine_cpus[@]} > 0)) || die "CPU reservation leaves no CPU for UltraKV"
engine_cpuset="$(join_cpus "${engine_cpus[@]}")"

printf 'Kernel affinity mask: %s\n' "$allowed_spec"
printf 'Usable online CPUs:   %s\n' "$(join_cpus "${usable_cpus[@]}")"
if [[ "$topology_mode" == "physical" ]]; then
  printf 'Topology mode:        physical core / SMT\n'
  printf 'Reserved core:        %s\n' "$reserved_group"
else
  printf 'Topology mode:        logical vCPU fallback (physical topology unavailable)\n'
  printf 'Reserved vCPU:        %s\n' "$reserved_group"
fi
printf 'UltraKV CPU set:      %s\n' "$engine_cpuset"

if [[ "$DRY_RUN" == true ]]; then
  exit 0
fi

[[ -x "$SERVER_BIN" ]] ||
  die "missing $SERVER_BIN; build with cargo build --release --locked --bin ultra-kv"
[[ -x "$AGENT_BIN" ]] ||
  die "missing $AGENT_BIN; build with cargo build --release --locked --bin benchmark_metrics_agent"

trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

ULTRA_KV_ENGINE=hot taskset -c "$engine_cpuset" "$SERVER_BIN" &
SERVER_PID=$!
sleep 0.2
kill -0 "$SERVER_PID" 2>/dev/null || {
  wait "$SERVER_PID" || true
  die "UltraKV exited during startup"
}

ULTRA_KV_BENCH_METRICS_AGENT_ENABLED=true \
ULTRA_KV_BENCH_METRICS_AGENT_TARGET_PID="$SERVER_PID" \
ULTRA_KV_BENCH_METRICS_AGENT_EXPECTED_EXECUTABLE=ultra-kv \
"$AGENT_BIN" &
AGENT_PID=$!
sleep 0.4
kill -0 "$AGENT_PID" 2>/dev/null || {
  wait "$AGENT_PID" || true
  die "benchmark metrics agent exited during startup"
}

printf 'UltraKV PID: %s\n' "$SERVER_PID"
printf 'Metrics agent PID: %s\n' "$AGENT_PID"
printf 'Both processes are active; press Ctrl+C to stop them together.\n'

set +e
wait -n "$SERVER_PID" "$AGENT_PID"
child_status=$?
set -e
exit "$child_status"
