use ultra_kv::benchmark_framework::metrics::remote_agent::run_metrics_agent_from_env;

#[tokio::main(flavor = "current_thread")]
async fn main() -> anyhow::Result<()> {
    run_metrics_agent_from_env().await
}
