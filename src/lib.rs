pub mod config;
pub mod gmail;
pub mod hash;
pub mod pop3;
pub mod state;

use crate::config::ResolvedConfig;
use crate::gmail::GmailClient;
use crate::pop3::Pop3Session;
use crate::state::StateStore;
use anyhow::{Context, Result};
use tracing::{error, info_span, warn};

pub async fn run_once(config: &ResolvedConfig) -> Result<()> {
    let state = StateStore::new(&config.service.db_path).await?;
    state.init().await?;

    let gmail = GmailClient::new_from_oauth(&config.gmail).await?;

    for account in &config.pop3.accounts {
        let span = info_span!("account", account_id = %account.id);
        let _guard = span.enter();

        let label_name = format!("{}/{}", config.gmail.label_name, account.id);
        let label_id = gmail.ensure_label(&label_name).await?;

        match Pop3Session::connect(account, config.pop3.use_tls, config.pop3.insecure_tls)
            .await
        {
            Ok(mut session) => {
                if let Err(err) = process_account(
                    &mut session,
                    &state,
                    &gmail,
                    &label_id,
                    &account.id,
                    config,
                )
                .await
                {
                    error!(error = %err, "account processing failed");
                }
                if let Err(err) = session.quit().await {
                    warn!(error = %err, "pop3 quit failed");
                }
            }
            Err(err) => {
                error!(error = %err, "pop3 connect failed");
            }
        }
    }

    Ok(())
}

pub async fn process_account(
    session: &mut Pop3Session,
    state: &StateStore,
    gmail: &GmailClient,
    label_id: &str,
    account_id: &str,
    config: &ResolvedConfig,
) -> Result<()> {
    let span = info_span!("process_account", account_id = %account_id);
    let _guard = span.enter();

    let list = session.uidl().await?;
    let mut processed = 0u32;

    for msg in list {
        if let Some(max) = config.service.max_messages_per_run
            && processed >= max
        {
            break;
        }

        let span = info_span!(
            "message",
            uidl = %msg.uidl,
            msg_num = msg.msg_num,
            sha256_prefix = tracing::field::Empty,
            gmail_msg_id = tracing::field::Empty
        );
        let _guard = span.enter();

        if state.is_done_by_uidl(account_id, &msg.uidl).await? {
            continue;
        }

        let raw = match session.retr(msg.msg_num).await {
            Ok(bytes) => bytes,
            Err(err) => {
                warn!(error = %err, "retr failed");
                continue;
            }
        };

        let sha256 = hash::sha256_hex(&raw);
        let sha256_prefix = &sha256[..12.min(sha256.len())];
        tracing::Span::current().record("sha256_prefix", sha256_prefix);
        tracing::info!(sha256_prefix = %sha256_prefix);

        if state.is_done_by_sha256(account_id, &sha256).await? {
            continue;
        }

        state.mark_pending(account_id, &msg.uidl, &sha256).await?;

        let gmail_msg_id = gmail.import_message(&raw).await.context("gmail import")?;
        tracing::Span::current().record("gmail_msg_id", gmail_msg_id.as_str());
        tracing::info!(gmail_msg_id = %gmail_msg_id);

        gmail
            .add_label(&gmail_msg_id, label_id)
            .await
            .context("gmail label")?;

        state
            .mark_done(account_id, &msg.uidl, &sha256, &gmail_msg_id)
            .await?;

        if config.pop3.delete_after_success
            && let Err(err) = session.dele(msg.msg_num).await
        {
            error!(error = %err, "dele failed");
        }

        processed += 1;
    }

    Ok(())
}
