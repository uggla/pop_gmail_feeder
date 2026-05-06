use anyhow::{Context, Result};
use free_pop3_to_gmail::config::load_config;
use free_pop3_to_gmail::run_once;
use std::path::Path;
use std::time::Duration;
use tracing::error;
use tracing_subscriber::fmt;
use tracing_subscriber::fmt::format::FmtSpan;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

#[tokio::main]
async fn main() -> Result<()> {
    let env_filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| "info".into());

    std::fs::create_dir_all(Path::new("logs"))?;
    let file_appender = tracing_appender::rolling::never("logs", "app.log");
    let (non_blocking, _log_guard) = tracing_appender::non_blocking(file_appender);

    let file_layer = fmt::layer()
        .with_writer(non_blocking)
        .with_ansi(false)
        .with_target(false)
        .with_file(false)
        .with_line_number(false)
        .with_span_events(FmtSpan::CLOSE)
        .compact();

    let stdout_layer = fmt::layer()
        .with_target(false)
        .with_file(false)
        .with_line_number(false)
        .with_span_events(FmtSpan::CLOSE)
        .compact();

    tracing_subscriber::registry()
        .with(env_filter)
        .with(file_layer)
        .with(stdout_layer)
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
