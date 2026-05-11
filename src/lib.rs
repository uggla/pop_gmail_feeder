pub mod config;
pub mod gmail;
pub mod hash;
pub mod pop3;
pub mod state;

use crate::config::ResolvedConfig;
use crate::gmail::GmailClient;
use crate::pop3::Pop3Session;
use crate::state::{PendingClaim, StateStore};
use anyhow::{Context, Result};
use std::path::{Path, PathBuf};
use tokio::task::JoinSet;
use tracing::{error, info, info_span, instrument, warn, Instrument};

struct ProcessResult {
    outcome: MessageOutcome,
    delete_msg_num: Option<u32>,
}

enum MessageOutcome {
    Imported,
    SkippedDoneUidl,
    SkippedDuplicateSha,
    Failed,
}

pub async fn run_once(config: &ResolvedConfig) -> Result<()> {
    let state = StateStore::new(&config.service.db_path).await?;
    state.init().await?;

    let gmail = GmailClient::new_from_oauth(&config.gmail).await?;

    for account in &config.pop3.accounts {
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
                    &label_name,
                    account,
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

#[instrument(skip(session, state, gmail, account, config, label_id), fields(account_id = %account.id))]
pub async fn process_account(
    session: &mut Pop3Session,
    state: &StateStore,
    gmail: &GmailClient,
    label_id: &str,
    label_name: &str,
    account: &crate::config::ResolvedPop3Account,
    config: &ResolvedConfig,
) -> Result<()> {
    let start = std::time::Instant::now();
    let list = session.uidl().await?;
    let uidl_count = list.len();
    let max_messages = config.service.max_messages_per_run;
    let worker_count = config.service.worker_count;
    let mut processed = 0u32;
    let mut skipped_done_uidl = 0u32;
    let mut skipped_duplicate_sha = 0u32;
    let mut failed = 0u32;
    let mut retr_failed = 0u32;
    let mut join_set = JoinSet::<Result<ProcessResult>>::new();
    let mut iter = list.into_iter();
    let mut delete_msg_nums = Vec::new();
    let failed_dir = failed_messages_dir(&config.service.db_path);

    info!(
        uidl_count,
        worker_count,
        max_messages_per_run = max_messages,
        "account_scan_started"
    );

    loop {
        while join_set.len() < worker_count {
            if let Some(max) = max_messages
                && processed >= max
            {
                break;
            }

            let Some(msg) = iter.next() else {
                break;
            };

            let span = info_span!(
                "pop3_fetch",
                account_id = %account.id,
                uidl = %msg.uidl,
                msg_num = msg.msg_num,
                sha256_prefix = tracing::field::Empty,
                gmail_msg_id = tracing::field::Empty
            );

            if state.is_done_by_uidl(&account.id, &msg.uidl).await? {
                async {
                    info!("message_skipped_uidl_already_done");
                }
                .instrument(span)
                .await;
                skipped_done_uidl += 1;
                continue;
            }

            let raw = match session.retr(msg.msg_num).await {
                Ok(bytes) => bytes,
                Err(err) => {
                    async {
                        warn!(error = %err, "message_retr_failed");
                    }
                    .instrument(span)
                    .await;
                    retr_failed += 1;
                    continue;
                }
            };

            join_set.spawn(process_message(
                account.id.clone(),
                msg,
                raw,
                state.clone(),
                gmail.clone(),
                label_id.to_string(),
                label_name.to_string(),
                failed_dir.clone(),
                config.pop3.delete_after_success,
            ));
        }

        if join_set.is_empty() {
            break;
        }

        let result = join_processed_result(&mut join_set).await?;
        match result.outcome {
            MessageOutcome::Imported => processed += 1,
            MessageOutcome::SkippedDoneUidl => skipped_done_uidl += 1,
            MessageOutcome::SkippedDuplicateSha => skipped_duplicate_sha += 1,
            MessageOutcome::Failed => failed += 1,
        }
        if let Some(msg_num) = result.delete_msg_num {
            delete_msg_nums.push(msg_num);
        }
    }

    let deleted_count = delete_msg_nums.len();

    if config.pop3.delete_after_success {
        for msg_num in delete_msg_nums {
            dele(session, msg_num).await;
        }
    }

    info!(
        uidl_count,
        imported_count = processed,
        skipped_done_uidl,
        skipped_duplicate_sha,
        failed_count = failed,
        retr_failed_count = retr_failed,
        deleted_count,
        elapsed_secs = start.elapsed().as_secs_f64(),
        "account_scan_completed"
    );
    Ok(())
}

async fn join_processed_result(join_set: &mut JoinSet<Result<ProcessResult>>) -> Result<ProcessResult> {
    match join_set.join_next().await {
        Some(Ok(Ok(result))) => Ok(result),
        Some(Ok(Err(err))) => Err(err),
        Some(Err(err)) => Err(err.into()),
        None => Ok(ProcessResult {
            outcome: MessageOutcome::SkippedDoneUidl,
            delete_msg_num: None,
        }),
    }
}

async fn process_message(
    account_id: String,
    msg: crate::pop3::Pop3Message,
    raw: Vec<u8>,
    state: StateStore,
    gmail: GmailClient,
    label_id: String,
    label_name: String,
    failed_dir: PathBuf,
    delete_after_success: bool,
) -> Result<ProcessResult> {
    let span = info_span!(
        "message_process",
        account_id = %account_id,
        uidl = %msg.uidl,
        msg_num = msg.msg_num,
        sha256_prefix = tracing::field::Empty,
        gmail_msg_id = tracing::field::Empty
    );

    async move {
        let sha256 = hash::sha256_hex(&raw);
        record_sha256_prefix(&sha256);

        match state.claim_pending(&account_id, &msg.uidl, &sha256).await? {
            PendingClaim::AlreadyDoneByUidl => {
                info!("message_skipped_uidl_already_done");
                return Ok(ProcessResult {
                    outcome: MessageOutcome::SkippedDoneUidl,
                    delete_msg_num: None,
                });
            }
            PendingClaim::DuplicateSha => {
                info!("message_skipped_duplicate_sha");
                return Ok(ProcessResult {
                    outcome: MessageOutcome::SkippedDuplicateSha,
                    delete_msg_num: None,
                });
            }
            PendingClaim::Claimed => {}
        }

        let gmail_msg_id = match gmail.import_message(&raw).await.context("gmail import") {
            Ok(gmail_msg_id) => gmail_msg_id,
            Err(err) => {
                return handle_message_failure(
                    &state,
                    &failed_dir,
                    &account_id,
                    &msg,
                    &raw,
                    &sha256,
                    "gmail_import",
                    err,
                )
                .await;
            }
        };
        record_gmail_msg_id(&gmail_msg_id);

        if let Err(err) = apply_label(&gmail, &gmail_msg_id, &label_id, &label_name).await {
            return handle_message_failure(
                &state,
                &failed_dir,
                &account_id,
                &msg,
                &raw,
                &sha256,
                "gmail_label",
                err,
            )
            .await;
        }

        state
            .mark_done(&account_id, &msg.uidl, &sha256, &gmail_msg_id)
            .await?;

        Ok(ProcessResult {
            outcome: MessageOutcome::Imported,
            delete_msg_num: delete_after_success.then_some(msg.msg_num),
        })
    }
    .instrument(span)
    .await
}

async fn handle_message_failure(
    state: &StateStore,
    failed_dir: &Path,
    account_id: &str,
    msg: &crate::pop3::Pop3Message,
    raw: &[u8],
    sha256: &str,
    stage: &'static str,
    err: anyhow::Error,
) -> Result<ProcessResult> {
    let archive_path = archive_failed_message(failed_dir, account_id, &msg.uidl, sha256, raw);
    match &archive_path {
        Ok(path) => error!(
            stage,
            archive_path = %path.display(),
            error = %err,
            "message_processing_failed"
        ),
        Err(archive_err) => error!(
            stage,
            archive_error = %archive_err,
            error = %err,
            "message_processing_failed"
        ),
    }

    let failure_text = format!("{stage}: {err}");
    state
        .mark_failed(account_id, &msg.uidl, sha256, &failure_text)
        .await?;

    Ok(ProcessResult {
        outcome: MessageOutcome::Failed,
        delete_msg_num: None,
    })
}

fn archive_failed_message(
    failed_dir: &Path,
    account_id: &str,
    uidl: &str,
    sha256: &str,
    raw: &[u8],
) -> Result<PathBuf> {
    std::fs::create_dir_all(failed_dir)?;
    let sha256_prefix = &sha256[..sha256.len().min(12)];
    let timestamp = chrono_like_timestamp();
    let file_name = format!(
        "{timestamp}_{account_id}_{}_{}.eml",
        sanitize_path_component(uidl),
        sha256_prefix
    );
    let path = failed_dir.join(file_name);
    std::fs::write(&path, raw)?;
    Ok(path)
}

fn failed_messages_dir(db_path: &Path) -> PathBuf {
    let state_dir = db_path.parent().unwrap_or_else(|| Path::new("."));
    let app_dir = if state_dir.file_name().is_some_and(|name| name == "state") {
        state_dir.parent().unwrap_or(state_dir)
    } else {
        state_dir
    };
    app_dir.join("logs").join("failed")
}

fn sanitize_path_component(value: &str) -> String {
    value
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || ch == '-' || ch == '_' {
                ch
            } else {
                '_'
            }
        })
        .collect()
}

fn chrono_like_timestamp() -> String {
    use std::time::{SystemTime, UNIX_EPOCH};

    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    format!("{}_{:09}", now.as_secs(), now.subsec_nanos())
}

async fn apply_label(
    gmail: &GmailClient,
    gmail_msg_id: &str,
    label_id: &str,
    label_name: &str,
) -> Result<()> {
    gmail
        .add_labels(gmail_msg_id, &[label_id, "UNREAD", "INBOX"])
        .await
        .context("gmail label")?;
    info!(label = %label_name, "gmail_label_applied");
    Ok(())
}

async fn dele(session: &mut Pop3Session, msg_num: u32) {
    if let Err(err) = session.dele(msg_num).await {
        error!(error = %err, "pop3_delete_failed");
    } else {
        info!(msg_num = msg_num, "pop3_message_deleted");
    }
}

fn record_sha256_prefix(sha256: &str) -> String {
    let prefix = sha256[..12.min(sha256.len())].to_string();
    tracing::Span::current().record("sha256_prefix", prefix.as_str());
    info!(sha256_prefix = %prefix, "message_hashed");
    prefix
}

fn record_gmail_msg_id(gmail_msg_id: &str) {
    tracing::Span::current().record("gmail_msg_id", gmail_msg_id);
    info!(gmail_msg_id = %gmail_msg_id, "gmail_message_imported");
}
