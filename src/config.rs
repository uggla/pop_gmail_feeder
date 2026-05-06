use anyhow::{anyhow, Context, Result};
use config::{Config, Environment, File};
use secrecy::SecretString;
use serde::Deserialize;
use std::collections::HashSet;
use std::env;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Deserialize)]
pub struct AppConfig {
    pub gmail: GmailConfig,
    pub service: ServiceConfig,
    pub pop3: Pop3Config,
}

#[derive(Debug, Clone, Deserialize)]
pub struct GmailConfig {
    pub label_name: String,
    pub oauth_client_secret_path: PathBuf,
    pub oauth_token_cache_path: PathBuf,
    #[serde(default)]
    pub base_url: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ServiceConfig {
    pub db_path: PathBuf,
    pub max_messages_per_run: Option<u32>,
    pub polling_interval_seconds: Option<u64>,
    #[serde(default = "default_worker_count")]
    pub worker_count: usize,
}

fn default_worker_count() -> usize {
    4
}

#[derive(Debug, Clone, Deserialize)]
pub struct Pop3Config {
    pub delete_after_success: bool,
    pub accounts: Vec<Pop3Account>,
    #[serde(default = "default_use_tls")]
    pub use_tls: bool,
    #[serde(default)]
    pub insecure_tls: bool,
}

fn default_use_tls() -> bool {
    true
}

#[derive(Debug, Clone, Deserialize)]
pub struct Pop3Account {
    pub id: String,
    pub host: String,
    pub port: u16,
    pub username: String,
    pub password_env: String,
}

#[derive(Debug, Clone)]
pub struct ResolvedConfig {
    pub gmail: GmailConfig,
    pub service: ServiceConfig,
    pub pop3: ResolvedPop3Config,
}

#[derive(Debug, Clone)]
pub struct ResolvedPop3Config {
    pub delete_after_success: bool,
    pub accounts: Vec<ResolvedPop3Account>,
    pub use_tls: bool,
    pub insecure_tls: bool,
}

#[derive(Debug, Clone)]
pub struct ResolvedPop3Account {
    pub id: String,
    pub host: String,
    pub port: u16,
    pub username: String,
    pub password: SecretString,
}

pub fn load_config() -> Result<ResolvedConfig> {
    dotenvy::dotenv().ok();

    let config_path = env::var("APP__CONFIG_PATH").unwrap_or_else(|_| "config/config.toml".into());
    let cfg = load_app_config(Path::new(&config_path))?;
    validate_config(&cfg)?;
    resolve_config(cfg, &EnvSecretProvider)
}

fn load_app_config(path: &Path) -> Result<AppConfig> {
    let config = Config::builder()
        .add_source(File::from(path).required(true))
        .add_source(Environment::with_prefix("APP").separator("__"))
        .build()
        .context("build config")?;

    let cfg: AppConfig = config.try_deserialize().context("deserialize config")?;
    Ok(cfg)
}

fn validate_config(cfg: &AppConfig) -> Result<()> {
    if cfg.pop3.accounts.is_empty() {
        return Err(anyhow!("pop3.accounts must not be empty"));
    }

    if cfg.service.worker_count == 0 {
        return Err(anyhow!("service.worker_count must be greater than 0"));
    }

    let mut ids = HashSet::new();
    for account in &cfg.pop3.accounts {
        if !ids.insert(&account.id) {
            return Err(anyhow!("duplicate account id: {}", account.id));
        }
    }

    ensure_file_exists(&cfg.gmail.oauth_client_secret_path)?;
    Ok(())
}

fn ensure_file_exists(path: &Path) -> Result<()> {
    if !path.exists() {
        return Err(anyhow!("missing file: {}", path.display()));
    }
    Ok(())
}

fn resolve_config(cfg: AppConfig, secrets: &dyn SecretProvider) -> Result<ResolvedConfig> {
    let resolved_accounts = cfg
        .pop3
        .accounts
        .iter()
        .map(|account| {
            let password = secrets.get(&account.password_env)?;
            Ok(ResolvedPop3Account {
                id: account.id.clone(),
                host: account.host.clone(),
                port: account.port,
                username: account.username.clone(),
                password: SecretString::new(password.into_boxed_str()),
            })
        })
        .collect::<Result<Vec<_>>>()?;

    Ok(ResolvedConfig {
        gmail: cfg.gmail,
        service: cfg.service,
        pop3: ResolvedPop3Config {
            delete_after_success: cfg.pop3.delete_after_success,
            accounts: resolved_accounts,
            use_tls: cfg.pop3.use_tls,
            insecure_tls: cfg.pop3.insecure_tls,
        },
    })
}

trait SecretProvider {
    fn get(&self, key: &str) -> Result<String>;
}

struct EnvSecretProvider;

impl SecretProvider for EnvSecretProvider {
    fn get(&self, key: &str) -> Result<String> {
        env::var(key).map_err(|_| anyhow!("missing env var for POP3 password: {}", key))
    }
}

#[cfg(test)]
mod tests {
    use super::{resolve_config, AppConfig};
    use config::{Config, File};
    use std::collections::HashMap;
    use std::fs;
    use tempfile::tempdir;

    struct MapSecretProvider {
        secrets: HashMap<String, String>,
    }

    impl super::SecretProvider for MapSecretProvider {
        fn get(&self, key: &str) -> anyhow::Result<String> {
            self.secrets
                .get(key)
                .cloned()
                .ok_or_else(|| anyhow::anyhow!("missing env var for POP3 password: {}", key))
        }
    }

    #[test]
    fn load_config_with_overrides() {
        let dir = tempdir().unwrap();
        let config_path = dir.path().join("config.toml");
        let secrets_dir = dir.path().join("secrets");
        fs::create_dir_all(&secrets_dir).unwrap();
        fs::write(secrets_dir.join("client_secret.json"), "{}").unwrap();
        fs::write(secrets_dir.join("token.json"), "{}").unwrap();

        let client_secret = secrets_dir.join("client_secret.json");
        let token_path = secrets_dir.join("token.json");
        let config_body = format!(
            r#"
[gmail]
label_name = "Imported/Free"
oauth_client_secret_path = "{}"
oauth_token_cache_path = "{}"

[service]
db_path = "state/state.db"
worker_count = 4

[pop3]
delete_after_success = true

[[pop3.accounts]]
id = "acc1"
host = "pop.free.fr"
port = 995
username = "user@free.fr"
password_env = "POP_PASS_TEST"
"#,
            client_secret.display(),
            token_path.display()
        );
        fs::write(&config_path, config_body).unwrap();

        let config = Config::builder()
            .add_source(File::from(config_path.as_path()).required(true))
            .set_override("service.max_messages_per_run", 123)
            .unwrap()
            .build()
            .unwrap();
        let cfg: AppConfig = config.try_deserialize().unwrap();

        let secrets = MapSecretProvider {
            secrets: HashMap::from_iter([("POP_PASS_TEST".to_string(), "secret".to_string())]),
        };
        let cfg = resolve_config(cfg, &secrets).unwrap();
        assert_eq!(cfg.pop3.accounts.len(), 1);
        assert_eq!(cfg.gmail.label_name, "Imported/Free");
        assert_eq!(cfg.service.max_messages_per_run, Some(123));
        assert_eq!(cfg.service.worker_count, 4);
    }

    #[test]
    fn missing_password_env_is_error() {
        let dir = tempdir().unwrap();
        let config_path = dir.path().join("config.toml");
        let secrets_dir = dir.path().join("secrets");
        fs::create_dir_all(&secrets_dir).unwrap();
        fs::write(secrets_dir.join("client_secret.json"), "{}").unwrap();
        fs::write(secrets_dir.join("token.json"), "{}").unwrap();

        let missing_env = format!("POP_PASS_MISSING_{}", std::process::id());

        let client_secret = secrets_dir.join("client_secret.json");
        let token_path = secrets_dir.join("token.json");
        let config_body = format!(
            r#"
[gmail]
label_name = "Imported/Free"
oauth_client_secret_path = "{}"
oauth_token_cache_path = "{}"

[service]
db_path = "state/state.db"

[pop3]
delete_after_success = true

[[pop3.accounts]]
id = "acc1"
host = "pop.free.fr"
port = 995
username = "user@free.fr"
password_env = "{}"
"#,
            client_secret.display(),
            token_path.display(),
            missing_env
        );
        fs::write(&config_path, config_body).unwrap();

        let config = Config::builder()
            .add_source(File::from(config_path.as_path()).required(true))
            .build()
            .unwrap();
        let cfg: AppConfig = config.try_deserialize().unwrap();
        let secrets = MapSecretProvider {
            secrets: HashMap::new(),
        };

        assert!(resolve_config(cfg, &secrets).is_err());
    }
}
