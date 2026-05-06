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
    RetrFailed,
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
    let mut retr_failed = 0u32;
    let mut join_set = JoinSet::<Result<ProcessResult>>::new();
    let mut iter = list.into_iter();
    let mut delete_msg_nums = Vec::new();

    info!(
        uidl_count,
        worker_count,
        max_messages_per_run = max_messages,
        "process_account_start"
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

            join_set.spawn(process_message(
                account.clone(),
                msg,
                state.clone(),
                gmail.clone(),
                label_id.to_string(),
                label_name.to_string(),
                config.pop3.delete_after_success,
                config.pop3.use_tls,
                config.pop3.insecure_tls,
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
            MessageOutcome::RetrFailed => retr_failed += 1,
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
        retr_failed_count = retr_failed,
        deleted_count,
        elapsed_secs = start.elapsed().as_secs_f64(),
        "process_account_summary"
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
    account: crate::config::ResolvedPop3Account,
    msg: crate::pop3::Pop3Message,
    state: StateStore,
    gmail: GmailClient,
    label_id: String,
    label_name: String,
    delete_after_success: bool,
    use_tls: bool,
    insecure_tls: bool,
) -> Result<ProcessResult> {
    let account_id = account.id.clone();
    let span = info_span!(
        "message",
        account_id = %account_id,
        uidl = %msg.uidl,
        msg_num = msg.msg_num,
        sha256_prefix = tracing::field::Empty,
        gmail_msg_id = tracing::field::Empty
    );

    async move {
        if state.is_done_by_uidl(&account_id, &msg.uidl).await? {
            info!("skip uidl already done");
            return Ok(ProcessResult {
                outcome: MessageOutcome::SkippedDoneUidl,
                delete_msg_num: None,
            });
        }

        let mut session = Pop3Session::connect(&account, use_tls, insecure_tls).await?;
        let result: Result<ProcessResult> = async {
            let raw = match session.retr(msg.msg_num).await {
                Ok(bytes) => bytes,
                Err(err) => {
                    warn!(error = %err, "retr failed");
                    return Ok(ProcessResult {
                        outcome: MessageOutcome::RetrFailed,
                        delete_msg_num: None,
                    });
                }
            };

            let sha256 = hash::sha256_hex(&raw);
            record_sha256_prefix(&sha256);

            match state.claim_pending(&account_id, &msg.uidl, &sha256).await? {
                PendingClaim::AlreadyDoneByUidl => {
                    info!("skip uidl already done");
                    return Ok(ProcessResult {
                        outcome: MessageOutcome::SkippedDoneUidl,
                        delete_msg_num: None,
                    });
                }
                PendingClaim::DuplicateSha => {
                    info!("skip duplicate sha");
                    return Ok(ProcessResult {
                        outcome: MessageOutcome::SkippedDuplicateSha,
                        delete_msg_num: None,
                    });
                }
                PendingClaim::Claimed => {}
            }

            let gmail_msg_id = gmail.import_message(&raw).await.context("gmail import")?;
            record_gmail_msg_id(&gmail_msg_id);

            apply_label(&gmail, &gmail_msg_id, &label_id, &label_name).await?;

            state
                .mark_done(&account_id, &msg.uidl, &sha256, &gmail_msg_id)
                .await?;

            Ok(ProcessResult {
                outcome: MessageOutcome::Imported,
                delete_msg_num: delete_after_success.then_some(msg.msg_num),
            })
        }
        .await;

        if let Err(err) = session.quit().await {
            warn!(error = %err, "pop3 quit failed");
        }

        result
    }
    .instrument(span)
    .await
}

async fn apply_label(
    gmail: &GmailClient,
    gmail_msg_id: &str,
    label_id: &str,
    label_name: &str,
) -> Result<()> {
    gmail
        .add_label(gmail_msg_id, label_id)
        .await
        .context("gmail label")?;
    info!(label = %label_name, "applied");
    Ok(())
}

async fn dele(session: &mut Pop3Session, msg_num: u32) {
    if let Err(err) = session.dele(msg_num).await {
        error!(error = %err, "dele failed");
    } else {
        info!(msg_num = msg_num, "deleted");
    }
}

fn record_sha256_prefix(sha256: &str) -> String {
    let prefix = sha256[..12.min(sha256.len())].to_string();
    tracing::Span::current().record("sha256_prefix", prefix.as_str());
    info!(sha256_prefix = %prefix);
    prefix
}

fn record_gmail_msg_id(gmail_msg_id: &str) {
    tracing::Span::current().record("gmail_msg_id", gmail_msg_id);
    info!(gmail_msg_id = %gmail_msg_id);
}
