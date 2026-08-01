use std::io::Write;
use std::path::Path;

use anyhow::{Context, Result};

use crate::benchmark_framework::model::BenchmarkReport;

pub fn write_json(report: &BenchmarkReport, path: &Path) -> Result<()> {
    let mut file = std::fs::File::create(path)
        .with_context(|| format!("open json report {}", path.display()))?;
    write_json_to_writer(report, &mut file)
}

pub(super) fn write_json_to_writer(
    report: &BenchmarkReport,
    destination: &mut dyn Write,
) -> Result<()> {
    serde_json::to_writer_pretty(destination, report)
        .context("serialize benchmark report json failed")
}
