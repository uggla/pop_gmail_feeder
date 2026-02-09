use anyhow::{Context, Result};
use free_pop3_to_gmail::config::load_config;
use free_pop3_to_gmail::run_once;
use std::time::Duration;
use tracing::error;

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info".into()),
        )
        .init();

    let config = load_config().context("load config")?;

    if let Some(interval) = config.service.polling_interval_seconds {
        loop {
            if let Err(err) = run_once(&config).await {
                error!(error = %err, "run failed");
            }
            tokio::time::sleep(Duration::from_secs(interval)).await;
        }
    } else {
        run_once(&config).await?;
    }

    Ok(())
}
