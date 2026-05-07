use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use free_pop3_to_gmail::config::{GmailConfig, ResolvedConfig, ResolvedPop3Account, ResolvedPop3Config, ServiceConfig};
use free_pop3_to_gmail::gmail::GmailClient;
use free_pop3_to_gmail::pop3::Pop3Session;
use free_pop3_to_gmail::process_account;
use free_pop3_to_gmail::state::StateStore;
use secrecy::SecretString;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tempfile::tempdir;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::time::{sleep, Duration, Instant};
use wiremock::matchers::{body_string_contains, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

async fn start_fake_pop3(messages: Vec<(u32, String, Vec<u8>)>) -> (String, Arc<Mutex<Vec<String>>>) {
    let (addr, commands, _) =
        start_fake_pop3_with_options(messages, Duration::ZERO).await;
    (addr, commands)
}

fn failed_dir_for(db_path: &std::path::Path) -> PathBuf {
    db_path
        .parent()
        .unwrap()
        .join("logs")
        .join("failed")
}

async fn start_fake_pop3_with_options(
    messages: Vec<(u32, String, Vec<u8>)>,
    retr_delay: Duration,
) -> (String, Arc<Mutex<Vec<String>>>, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let commands = Arc::new(Mutex::new(Vec::new()));
    let max_concurrent_retr = Arc::new(AtomicUsize::new(0));
    let in_flight_retr = Arc::new(AtomicUsize::new(0));

    tokio::spawn({
        let messages = Arc::new(messages);
        let commands = commands.clone();
        let max_concurrent_retr = max_concurrent_retr.clone();
        let in_flight_retr = in_flight_retr.clone();

        async move {
            while let Ok((stream, _)) = listener.accept().await {
                let messages = messages.clone();
                let commands = commands.clone();
                let max_concurrent_retr = max_concurrent_retr.clone();
                let in_flight_retr = in_flight_retr.clone();

                tokio::spawn(async move {
                    let mut reader = BufReader::new(stream);
                    let mut line = String::new();

                    {
                        let stream = reader.get_mut();
                        stream.write_all(b"+OK fake pop3\r\n").await.unwrap();
                        stream.flush().await.unwrap();
                    }

                    loop {
                        line.clear();
                        let n = reader.read_line(&mut line).await.unwrap();
                        if n == 0 {
                            break;
                        }
                        let cmd = line.trim_end_matches(['\r', '\n']).to_string();
                        commands.lock().unwrap().push(cmd.clone());

                        if cmd.starts_with("USER") || cmd.starts_with("PASS") {
                            let stream = reader.get_mut();
                            stream.write_all(b"+OK\r\n").await.unwrap();
                        } else if cmd == "UIDL" {
                            let stream = reader.get_mut();
                            stream.write_all(b"+OK\r\n").await.unwrap();
                            for (num, uidl, _) in messages.iter() {
                                let line = format!("{} {}\r\n", num, uidl);
                                stream.write_all(line.as_bytes()).await.unwrap();
                            }
                            stream.write_all(b".\r\n").await.unwrap();
                        } else if cmd.starts_with("RETR") {
                            let current = in_flight_retr.fetch_add(1, Ordering::SeqCst) + 1;
                            max_concurrent_retr.fetch_max(current, Ordering::SeqCst);
                            if !retr_delay.is_zero() {
                                sleep(retr_delay).await;
                            }

                            let stream = reader.get_mut();
                            stream.write_all(b"+OK\r\n").await.unwrap();
                            let parts: Vec<&str> = cmd.split_whitespace().collect();
                            let msg_num: u32 = parts[1].parse().unwrap();
                            let msg = messages.iter().find(|(n, _, _)| *n == msg_num).unwrap();
                            stream.write_all(&msg.2).await.unwrap();
                            if !msg.2.ends_with(b"\r\n") {
                                stream.write_all(b"\r\n").await.unwrap();
                            }
                            stream.write_all(b".\r\n").await.unwrap();
                            in_flight_retr.fetch_sub(1, Ordering::SeqCst);
                        } else if cmd.starts_with("DELE") {
                            let stream = reader.get_mut();
                            stream.write_all(b"+OK\r\n").await.unwrap();
                        } else if cmd == "QUIT" {
                            let stream = reader.get_mut();
                            stream.write_all(b"+OK\r\n").await.unwrap();
                            break;
                        } else {
                            let stream = reader.get_mut();
                            stream.write_all(b"-ERR\r\n").await.unwrap();
                        }
                        reader.get_mut().flush().await.unwrap();
                    }
                });
            }
        }
    });

    (addr.to_string(), commands, max_concurrent_retr)
}

#[tokio::test]
async fn pop3_to_gmail_success_path() {
    let mock = MockServer::start().await;

    Mock::given(method("GET"))
        .and(path("/gmail/v1/users/me/labels"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "labels": []
        })))
        .mount(&mock)
        .await;

    Mock::given(method("POST"))
        .and(path("/gmail/v1/users/me/labels"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "id": "label1",
            "name": "Imported/Free/acc1"
        })))
        .mount(&mock)
        .await;

    Mock::given(method("POST"))
        .and(path("/gmail/v1/users/me/messages/import"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "id": "msg1"
        })))
        .mount(&mock)
        .await;

    Mock::given(method("POST"))
        .and(path("/gmail/v1/users/me/messages/msg1/modify"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({})))
        .mount(&mock)
        .await;

    let raw = b"From: a@example.com\r\nTo: b@example.com\r\n\r\nHello".to_vec();
    let (addr, commands) = start_fake_pop3(vec![(1, "uidl1".into(), raw.clone())]).await;

    let temp = tempdir().unwrap();
    let db_path = temp.path().join("state.db");
    let state = StateStore::new(&db_path).await.unwrap();
    state.init().await.unwrap();

    let gmail = GmailClient::new_with_token(format!("{}/gmail/v1", mock.uri()), "token".into());
    let label_name = "Imported/Free/acc1";
    let label_id = gmail.ensure_label(label_name).await.unwrap();

    let cfg = ResolvedConfig {
        gmail: GmailConfig {
            label_name: "Imported/Free".into(),
            oauth_client_secret_path: PathBuf::from("secrets/client_secret.json"),
            oauth_token_cache_path: PathBuf::from("secrets/token.json"),
            base_url: Some(format!("{}/gmail/v1", mock.uri())),
        },
        service: ServiceConfig {
            db_path: db_path.clone(),
            max_messages_per_run: None,
            polling_interval_seconds: None,
            worker_count: 4,
        },
        pop3: ResolvedPop3Config {
            delete_after_success: true,
            accounts: vec![ResolvedPop3Account {
                id: "acc1".into(),
                host: "127.0.0.1".into(),
                port: addr.split(':').next_back().unwrap().parse().unwrap(),
                username: "user".into(),
                password: SecretString::new("pass".to_string().into_boxed_str()),
            }],
            use_tls: false,
            insecure_tls: false,
        },
    };

    let account = &cfg.pop3.accounts[0];
    let mut session = Pop3Session::connect(account, cfg.pop3.use_tls, cfg.pop3.insecure_tls)
        .await
        .unwrap();
    process_account(
        &mut session,
        &state,
        &gmail,
        &label_id,
        label_name,
        account,
        &cfg,
    )
        .await
        .unwrap();
    session.quit().await.unwrap();

    let cmds = commands.lock().unwrap().clone();
    assert!(cmds.iter().any(|c| c.starts_with("DELE")));
    assert!(state.is_done_by_uidl("acc1", "uidl1").await.unwrap());
}

#[tokio::test]
async fn pop3_label_failure_keeps_pending_and_no_dele() {
    let mock = MockServer::start().await;

    Mock::given(method("GET"))
        .and(path("/gmail/v1/users/me/labels"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "labels": []
        })))
        .mount(&mock)
        .await;

    Mock::given(method("POST"))
        .and(path("/gmail/v1/users/me/labels"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "id": "label1",
            "name": "Imported/Free/acc1"
        })))
        .mount(&mock)
        .await;

    Mock::given(method("POST"))
        .and(path("/gmail/v1/users/me/messages/import"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "id": "msg1"
        })))
        .mount(&mock)
        .await;

    Mock::given(method("POST"))
        .and(path("/gmail/v1/users/me/messages/msg1/modify"))
        .respond_with(ResponseTemplate::new(400))
        .mount(&mock)
        .await;

    let raw = b"From: a@example.com\r\nTo: b@example.com\r\n\r\nHello".to_vec();
    let (addr, commands) = start_fake_pop3(vec![(1, "uidl1".into(), raw.clone())]).await;

    let temp = tempdir().unwrap();
    let db_path = temp.path().join("state.db");
    let state = StateStore::new(&db_path).await.unwrap();
    state.init().await.unwrap();

    let gmail = GmailClient::new_with_token(format!("{}/gmail/v1", mock.uri()), "token".into());
    let label_name = "Imported/Free/acc1";
    let label_id = gmail.ensure_label(label_name).await.unwrap();

    let cfg = ResolvedConfig {
        gmail: GmailConfig {
            label_name: "Imported/Free".into(),
            oauth_client_secret_path: PathBuf::from("secrets/client_secret.json"),
            oauth_token_cache_path: PathBuf::from("secrets/token.json"),
            base_url: Some(format!("{}/gmail/v1", mock.uri())),
        },
        service: ServiceConfig {
            db_path: db_path.clone(),
            max_messages_per_run: None,
            polling_interval_seconds: None,
            worker_count: 4,
        },
        pop3: ResolvedPop3Config {
            delete_after_success: true,
            accounts: vec![ResolvedPop3Account {
                id: "acc1".into(),
                host: "127.0.0.1".into(),
                port: addr.split(':').next_back().unwrap().parse().unwrap(),
                username: "user".into(),
                password: SecretString::new("pass".to_string().into_boxed_str()),
            }],
            use_tls: false,
            insecure_tls: false,
        },
    };

    let account = &cfg.pop3.accounts[0];
    let mut session = Pop3Session::connect(account, cfg.pop3.use_tls, cfg.pop3.insecure_tls)
        .await
        .unwrap();
    let result = process_account(
        &mut session,
        &state,
        &gmail,
        &label_id,
        label_name,
        account,
        &cfg,
    )
    .await;
    assert!(result.is_ok());
    session.quit().await.unwrap();

    let cmds = commands.lock().unwrap().clone();
    assert!(!cmds.iter().any(|c| c.starts_with("DELE")));
    assert!(!state.is_done_by_uidl("acc1", "uidl1").await.unwrap());
    let failed_dir = failed_dir_for(&db_path);
    let failed_files: Vec<_> = std::fs::read_dir(&failed_dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    assert_eq!(failed_files.len(), 1);
    let archived = std::fs::read(&failed_files[0]).unwrap();
    assert!(archived.starts_with(&raw));
}

#[tokio::test]
async fn message_failure_does_not_stop_other_messages() {
    let mock = MockServer::start().await;

    Mock::given(method("GET"))
        .and(path("/gmail/v1/users/me/labels"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "labels": []
        })))
        .mount(&mock)
        .await;

    Mock::given(method("POST"))
        .and(path("/gmail/v1/users/me/labels"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "id": "label1",
            "name": "Imported/Free/acc1"
        })))
        .mount(&mock)
        .await;

    Mock::given(method("POST"))
        .and(path("/gmail/v1/users/me/messages/msg-ok/modify"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({})))
        .mount(&mock)
        .await;

    let raw_fail = b"Subject: FAIL\r\n\r\nfirst".to_vec();
    let raw_ok = b"Subject: OK\r\n\r\nsecond".to_vec();
    let raw_fail_b64 = URL_SAFE_NO_PAD.encode(&raw_fail);
    let raw_ok_b64 = URL_SAFE_NO_PAD.encode(&raw_ok);

    Mock::given(method("POST"))
        .and(path("/gmail/v1/users/me/messages/import"))
        .and(body_string_contains(&raw_fail_b64))
        .respond_with(ResponseTemplate::new(400))
        .mount(&mock)
        .await;

    Mock::given(method("POST"))
        .and(path("/gmail/v1/users/me/messages/import"))
        .and(body_string_contains(&raw_ok_b64))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "id": "msg-ok"
        })))
        .mount(&mock)
        .await;

    let (addr, commands) = start_fake_pop3(vec![
        (1, "uidl1".into(), raw_fail.clone()),
        (2, "uidl2".into(), raw_ok.clone()),
    ])
    .await;

    let temp = tempdir().unwrap();
    let db_path = temp.path().join("state.db");
    let state = StateStore::new(&db_path).await.unwrap();
    state.init().await.unwrap();

    let gmail = GmailClient::new_with_token(format!("{}/gmail/v1", mock.uri()), "token".into());
    let label_name = "Imported/Free/acc1";
    let label_id = gmail.ensure_label(label_name).await.unwrap();

    let cfg = ResolvedConfig {
        gmail: GmailConfig {
            label_name: "Imported/Free".into(),
            oauth_client_secret_path: PathBuf::from("secrets/client_secret.json"),
            oauth_token_cache_path: PathBuf::from("secrets/token.json"),
            base_url: Some(format!("{}/gmail/v1", mock.uri())),
        },
        service: ServiceConfig {
            db_path: db_path.clone(),
            max_messages_per_run: None,
            polling_interval_seconds: None,
            worker_count: 1,
        },
        pop3: ResolvedPop3Config {
            delete_after_success: true,
            accounts: vec![ResolvedPop3Account {
                id: "acc1".into(),
                host: "127.0.0.1".into(),
                port: addr.split(':').next_back().unwrap().parse().unwrap(),
                username: "user".into(),
                password: SecretString::new("pass".to_string().into_boxed_str()),
            }],
            use_tls: false,
            insecure_tls: false,
        },
    };

    let account = &cfg.pop3.accounts[0];
    let mut session = Pop3Session::connect(account, cfg.pop3.use_tls, cfg.pop3.insecure_tls)
        .await
        .unwrap();
    process_account(
        &mut session,
        &state,
        &gmail,
        &label_id,
        label_name,
        account,
        &cfg,
    )
    .await
    .unwrap();
    session.quit().await.unwrap();

    let cmds = commands.lock().unwrap().clone();
    assert!(cmds.iter().any(|c| c == "DELE 2"));
    assert!(!cmds.iter().any(|c| c == "DELE 1"));
    assert!(!state.is_done_by_uidl("acc1", "uidl1").await.unwrap());
    assert!(state.is_done_by_uidl("acc1", "uidl2").await.unwrap());
    let failed_files: Vec<_> = std::fs::read_dir(failed_dir_for(&db_path))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    assert_eq!(failed_files.len(), 1);
    let archived = std::fs::read(&failed_files[0]).unwrap();
    assert!(archived.starts_with(&raw_fail));
}

#[tokio::test]
async fn failed_message_is_retried_on_next_run() {
    let raw = b"From: a@example.com\r\nSubject: retry\r\n\r\nHello".to_vec();
    let (addr, commands) = start_fake_pop3(vec![(1, "uidl1".into(), raw.clone())]).await;

    let temp = tempdir().unwrap();
    let db_path = temp.path().join("state.db");
    let state = StateStore::new(&db_path).await.unwrap();
    state.init().await.unwrap();

    let failing_mock = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/gmail/v1/users/me/labels"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "labels": []
        })))
        .mount(&failing_mock)
        .await;
    Mock::given(method("POST"))
        .and(path("/gmail/v1/users/me/labels"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "id": "label1",
            "name": "Imported/Free/acc1"
        })))
        .mount(&failing_mock)
        .await;
    Mock::given(method("POST"))
        .and(path("/gmail/v1/users/me/messages/import"))
        .respond_with(ResponseTemplate::new(500))
        .mount(&failing_mock)
        .await;

    let gmail_fail = GmailClient::new_with_token(
        format!("{}/gmail/v1", failing_mock.uri()),
        "token".into(),
    );
    let label_name = "Imported/Free/acc1";
    let label_id_fail = gmail_fail.ensure_label(label_name).await.unwrap();

    let cfg_fail = ResolvedConfig {
        gmail: GmailConfig {
            label_name: "Imported/Free".into(),
            oauth_client_secret_path: PathBuf::from("secrets/client_secret.json"),
            oauth_token_cache_path: PathBuf::from("secrets/token.json"),
            base_url: Some(format!("{}/gmail/v1", failing_mock.uri())),
        },
        service: ServiceConfig {
            db_path: db_path.clone(),
            max_messages_per_run: None,
            polling_interval_seconds: None,
            worker_count: 4,
        },
        pop3: ResolvedPop3Config {
            delete_after_success: true,
            accounts: vec![ResolvedPop3Account {
                id: "acc1".into(),
                host: "127.0.0.1".into(),
                port: addr.split(':').next_back().unwrap().parse().unwrap(),
                username: "user".into(),
                password: SecretString::new("pass".to_string().into_boxed_str()),
            }],
            use_tls: false,
            insecure_tls: false,
        },
    };

    let account = &cfg_fail.pop3.accounts[0];
    let mut first_session =
        Pop3Session::connect(account, cfg_fail.pop3.use_tls, cfg_fail.pop3.insecure_tls)
            .await
            .unwrap();
    process_account(
        &mut first_session,
        &state,
        &gmail_fail,
        &label_id_fail,
        label_name,
        account,
        &cfg_fail,
    )
    .await
    .unwrap();
    first_session.quit().await.unwrap();
    assert!(!state.is_done_by_uidl("acc1", "uidl1").await.unwrap());

    let success_mock = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/gmail/v1/users/me/labels"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "labels": []
        })))
        .mount(&success_mock)
        .await;
    Mock::given(method("POST"))
        .and(path("/gmail/v1/users/me/labels"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "id": "label1",
            "name": "Imported/Free/acc1"
        })))
        .mount(&success_mock)
        .await;
    Mock::given(method("POST"))
        .and(path("/gmail/v1/users/me/messages/import"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "id": "msg1"
        })))
        .mount(&success_mock)
        .await;
    Mock::given(method("POST"))
        .and(path("/gmail/v1/users/me/messages/msg1/modify"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({})))
        .mount(&success_mock)
        .await;

    let gmail_success = GmailClient::new_with_token(
        format!("{}/gmail/v1", success_mock.uri()),
        "token".into(),
    );
    let label_id_success = gmail_success.ensure_label(label_name).await.unwrap();

    let cfg_success = ResolvedConfig {
        gmail: GmailConfig {
            label_name: "Imported/Free".into(),
            oauth_client_secret_path: PathBuf::from("secrets/client_secret.json"),
            oauth_token_cache_path: PathBuf::from("secrets/token.json"),
            base_url: Some(format!("{}/gmail/v1", success_mock.uri())),
        },
        service: ServiceConfig {
            db_path: db_path.clone(),
            max_messages_per_run: None,
            polling_interval_seconds: None,
            worker_count: 4,
        },
        pop3: cfg_fail.pop3.clone(),
    };

    let mut second_session = Pop3Session::connect(
        account,
        cfg_success.pop3.use_tls,
        cfg_success.pop3.insecure_tls,
    )
    .await
    .unwrap();
    process_account(
        &mut second_session,
        &state,
        &gmail_success,
        &label_id_success,
        label_name,
        account,
        &cfg_success,
    )
    .await
    .unwrap();
    second_session.quit().await.unwrap();

    let cmds = commands.lock().unwrap().clone();
    assert!(cmds.iter().any(|c| c == "DELE 1"));
    assert!(state.is_done_by_uidl("acc1", "uidl1").await.unwrap());
}

#[tokio::test]
async fn restart_skips_same_uidl() {
    let mock = MockServer::start().await;

    Mock::given(method("GET"))
        .and(path("/gmail/v1/users/me/labels"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "labels": []
        })))
        .mount(&mock)
        .await;

    Mock::given(method("POST"))
        .and(path("/gmail/v1/users/me/labels"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "id": "label1",
            "name": "Imported/Free/acc1"
        })))
        .mount(&mock)
        .await;

    Mock::given(method("POST"))
        .and(path("/gmail/v1/users/me/messages/import"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "id": "msg1"
        })))
        .mount(&mock)
        .await;

    Mock::given(method("POST"))
        .and(path("/gmail/v1/users/me/messages/msg1/modify"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({})))
        .mount(&mock)
        .await;

    let raw = b"From: a@example.com\r\nTo: b@example.com\r\n\r\nHello".to_vec();
    let temp = tempdir().unwrap();
    let db_path = temp.path().join("state.db");
    let state = StateStore::new(&db_path).await.unwrap();
    state.init().await.unwrap();

    let gmail = GmailClient::new_with_token(format!("{}/gmail/v1", mock.uri()), "token".into());
    let label_name = "Imported/Free/acc1";
    let label_id = gmail.ensure_label(label_name).await.unwrap();

    let cfg = ResolvedConfig {
        gmail: GmailConfig {
            label_name: "Imported/Free".into(),
            oauth_client_secret_path: PathBuf::from("secrets/client_secret.json"),
            oauth_token_cache_path: PathBuf::from("secrets/token.json"),
            base_url: Some(format!("{}/gmail/v1", mock.uri())),
        },
        service: ServiceConfig {
            db_path: db_path.clone(),
            max_messages_per_run: None,
            polling_interval_seconds: None,
            worker_count: 4,
        },
        pop3: ResolvedPop3Config {
            delete_after_success: true,
            accounts: vec![ResolvedPop3Account {
                id: "acc1".into(),
                host: "127.0.0.1".into(),
                port: 0,
                username: "user".into(),
                password: SecretString::new("pass".to_string().into_boxed_str()),
            }],
            use_tls: false,
            insecure_tls: false,
        },
    };

    let (addr1, _commands1) = start_fake_pop3(vec![(1, "uidl1".into(), raw.clone())]).await;
    let mut account = cfg.pop3.accounts[0].clone();
    account.port = addr1.split(':').next_back().unwrap().parse().unwrap();
    let mut session = Pop3Session::connect(&account, cfg.pop3.use_tls, cfg.pop3.insecure_tls)
        .await
        .unwrap();
    process_account(
        &mut session,
        &state,
        &gmail,
        &label_id,
        label_name,
        &account,
        &cfg,
    )
        .await
        .unwrap();
    session.quit().await.unwrap();

    let (addr2, commands2) = start_fake_pop3(vec![(1, "uidl1".into(), raw)]).await;
    let mut account2 = account.clone();
    account2.port = addr2.split(':').next_back().unwrap().parse().unwrap();
    let mut session2 = Pop3Session::connect(&account2, cfg.pop3.use_tls, cfg.pop3.insecure_tls)
        .await
        .unwrap();
    process_account(
        &mut session2,
        &state,
        &gmail,
        &label_id,
        label_name,
        &account2,
        &cfg,
    )
        .await
        .unwrap();
    session2.quit().await.unwrap();

    let cmds = commands2.lock().unwrap().clone();
    assert!(!cmds.iter().any(|c| c.starts_with("RETR")));
}

#[tokio::test]
async fn same_sha_different_uidl_skips_import() {
    let mock = MockServer::start().await;

    Mock::given(method("GET"))
        .and(path("/gmail/v1/users/me/labels"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "labels": []
        })))
        .mount(&mock)
        .await;

    Mock::given(method("POST"))
        .and(path("/gmail/v1/users/me/labels"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "id": "label1",
            "name": "Imported/Free/acc1"
        })))
        .mount(&mock)
        .await;

    Mock::given(method("POST"))
        .and(path("/gmail/v1/users/me/messages/import"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "id": "msg1"
        })))
        .mount(&mock)
        .await;

    Mock::given(method("POST"))
        .and(path("/gmail/v1/users/me/messages/msg1/modify"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({})))
        .mount(&mock)
        .await;

    let raw = b"From: a@example.com\r\nTo: b@example.com\r\n\r\nHello".to_vec();
    let temp = tempdir().unwrap();
    let db_path = temp.path().join("state.db");
    let state = StateStore::new(&db_path).await.unwrap();
    state.init().await.unwrap();

    let gmail = GmailClient::new_with_token(format!("{}/gmail/v1", mock.uri()), "token".into());
    let label_name = "Imported/Free/acc1";
    let label_id = gmail.ensure_label(label_name).await.unwrap();

    let cfg = ResolvedConfig {
        gmail: GmailConfig {
            label_name: "Imported/Free".into(),
            oauth_client_secret_path: PathBuf::from("secrets/client_secret.json"),
            oauth_token_cache_path: PathBuf::from("secrets/token.json"),
            base_url: Some(format!("{}/gmail/v1", mock.uri())),
        },
        service: ServiceConfig {
            db_path: db_path.clone(),
            max_messages_per_run: None,
            polling_interval_seconds: None,
            worker_count: 4,
        },
        pop3: ResolvedPop3Config {
            delete_after_success: true,
            accounts: vec![ResolvedPop3Account {
                id: "acc1".into(),
                host: "127.0.0.1".into(),
                port: 0,
                username: "user".into(),
                password: SecretString::new("pass".to_string().into_boxed_str()),
            }],
            use_tls: false,
            insecure_tls: false,
        },
    };

    let (addr1, _commands1) = start_fake_pop3(vec![(1, "uidl1".into(), raw.clone())]).await;
    let mut account = cfg.pop3.accounts[0].clone();
    account.port = addr1.split(':').next_back().unwrap().parse().unwrap();
    let mut session = Pop3Session::connect(&account, cfg.pop3.use_tls, cfg.pop3.insecure_tls)
        .await
        .unwrap();
    process_account(
        &mut session,
        &state,
        &gmail,
        &label_id,
        label_name,
        &account,
        &cfg,
    )
        .await
        .unwrap();
    session.quit().await.unwrap();

    let (addr2, commands2) = start_fake_pop3(vec![(1, "uidl2".into(), raw)]).await;
    let mut account2 = account.clone();
    account2.port = addr2.split(':').next_back().unwrap().parse().unwrap();
    let mut session2 = Pop3Session::connect(&account2, cfg.pop3.use_tls, cfg.pop3.insecure_tls)
        .await
        .unwrap();
    process_account(
        &mut session2,
        &state,
        &gmail,
        &label_id,
        label_name,
        &account2,
        &cfg,
    )
        .await
        .unwrap();
    session2.quit().await.unwrap();

    let cmds = commands2.lock().unwrap().clone();
    assert!(!cmds.iter().any(|c| c.starts_with("DELE")));

    let requests = mock.received_requests().await.unwrap();
    let import_calls = requests
        .iter()
        .filter(|req| req.url.path() == "/gmail/v1/users/me/messages/import")
        .count();
    assert_eq!(import_calls, 1);
}

#[tokio::test]
async fn process_account_processes_gmail_work_in_parallel() {
    let mock = MockServer::start().await;

    Mock::given(method("GET"))
        .and(path("/gmail/v1/users/me/labels"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "labels": []
        })))
        .mount(&mock)
        .await;

    Mock::given(method("POST"))
        .and(path("/gmail/v1/users/me/labels"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "id": "label1",
            "name": "Imported/Free/acc1"
        })))
        .mount(&mock)
        .await;

    Mock::given(method("POST"))
        .and(path("/gmail/v1/users/me/messages/import"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_delay(Duration::from_millis(150))
                .set_body_json(serde_json::json!({
                    "id": "msg1"
                })),
        )
        .mount(&mock)
        .await;

    Mock::given(method("POST"))
        .and(path("/gmail/v1/users/me/messages/msg1/modify"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_delay(Duration::from_millis(150))
                .set_body_json(serde_json::json!({})),
        )
        .mount(&mock)
        .await;

    let raw = b"From: a@example.com\r\nTo: b@example.com\r\n\r\nHello".to_vec();
    let messages = vec![
        (1, "uidl1".into(), raw.clone()),
        (2, "uidl2".into(), raw.clone()),
        (3, "uidl3".into(), raw.clone()),
        (4, "uidl4".into(), raw),
    ];
    let (addr, _commands, max_concurrent_retr) =
        start_fake_pop3_with_options(messages, Duration::ZERO).await;

    let temp = tempdir().unwrap();
    let db_path = temp.path().join("state.db");
    let state = StateStore::new(&db_path).await.unwrap();
    state.init().await.unwrap();

    let gmail = GmailClient::new_with_token(format!("{}/gmail/v1", mock.uri()), "token".into());
    let label_name = "Imported/Free/acc1";
    let label_id = gmail.ensure_label(label_name).await.unwrap();

    let cfg = ResolvedConfig {
        gmail: GmailConfig {
            label_name: "Imported/Free".into(),
            oauth_client_secret_path: PathBuf::from("secrets/client_secret.json"),
            oauth_token_cache_path: PathBuf::from("secrets/token.json"),
            base_url: Some(format!("{}/gmail/v1", mock.uri())),
        },
        service: ServiceConfig {
            db_path: db_path.clone(),
            max_messages_per_run: None,
            polling_interval_seconds: None,
            worker_count: 4,
        },
        pop3: ResolvedPop3Config {
            delete_after_success: true,
            accounts: vec![ResolvedPop3Account {
                id: "acc1".into(),
                host: "127.0.0.1".into(),
                port: addr.split(':').next_back().unwrap().parse().unwrap(),
                username: "user".into(),
                password: SecretString::new("pass".to_string().into_boxed_str()),
            }],
            use_tls: false,
            insecure_tls: false,
        },
    };

    let account = cfg.pop3.accounts[0].clone();
    let mut session = Pop3Session::connect(&account, cfg.pop3.use_tls, cfg.pop3.insecure_tls)
        .await
        .unwrap();
    let start = Instant::now();
    process_account(
        &mut session,
        &state,
        &gmail,
        &label_id,
        label_name,
        &account,
        &cfg,
    )
    .await
    .unwrap();
    session.quit().await.unwrap();

    assert!(max_concurrent_retr.load(Ordering::SeqCst) <= 1);
    assert!(start.elapsed() < Duration::from_millis(900));
}
