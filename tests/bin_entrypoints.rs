use tokio::process::Command;

#[tokio::test]
async fn telemetry_smoke_binary_rejects_extra_arguments() -> Result<(), Box<dyn std::error::Error>>
{
    let output = Command::new(env!("CARGO_BIN_EXE_telemetry_smoke"))
        .args(["127.0.0.1:1", "fixture", "extra"])
        .output()
        .await?;
    assert!(!output.status.success());
    assert!(String::from_utf8(output.stderr)?.contains("usage: telemetry_smoke"));
    Ok(())
}

#[tokio::test]
async fn warm_io_soak_binary_rejects_an_unknown_argument() -> Result<(), Box<dyn std::error::Error>>
{
    let output = Command::new(env!("CARGO_BIN_EXE_warm_io_soak"))
        .arg("--unknown-fixture-option")
        .arg("value")
        .output()
        .await?;
    assert!(!output.status.success());
    assert!(String::from_utf8(output.stderr)?.contains("unknown argument"));
    Ok(())
}
