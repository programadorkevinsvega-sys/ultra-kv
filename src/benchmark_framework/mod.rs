pub mod cache_path_diagnostic;
pub mod cli;
pub mod config;
pub mod engines;
mod environment;
pub mod graphs;
pub mod metrics;
pub mod model;
pub mod reports;
pub mod scenarios;

pub async fn run_cli(args: &[String]) -> anyhow::Result<()> {
    cli::run(args).await
}

pub async fn run_cache_path_diagnostic(args: &[String]) -> anyhow::Result<()> {
    cache_path_diagnostic::run(args).await
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]
    use super::run_cli;

    #[tokio::test]
    async fn cli_entrypoint_propagates_configuration_errors() {
        let error = run_cli(&["--unknown-option".to_string()])
            .await
            .expect_err("unknown option must fail");
        assert!(error.to_string().contains("unknown benchmark arg"));
    }
}
