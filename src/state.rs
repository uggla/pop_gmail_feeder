use anyhow::Result;
use sqlx::{sqlite::SqliteConnectOptions, sqlite::SqlitePoolOptions, SqlitePool};
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Clone)]
pub struct StateStore {
    pool: SqlitePool,
}

impl StateStore {
    pub async fn new(path: &Path) -> Result<Self> {
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)?;
        }
        let options = SqliteConnectOptions::new()
            .filename(path)
            .create_if_missing(true);
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(options)
            .await?;
        Ok(Self { pool })
    }

    pub async fn init(&self) -> Result<()> {
        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS processed (
              account_id TEXT NOT NULL,
              uidl       TEXT NOT NULL,
              sha256     TEXT NOT NULL,
              status     TEXT NOT NULL,
              gmail_msg_id TEXT,
              created_at INTEGER NOT NULL,
              updated_at INTEGER NOT NULL,
              PRIMARY KEY(account_id, uidl),
              UNIQUE(account_id, sha256)
            );
            "#,
        )
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn is_done_by_uidl(&self, account_id: &str, uidl: &str) -> Result<bool> {
        let row = sqlx::query_scalar::<_, String>(
            "SELECT status FROM processed WHERE account_id = ? AND uidl = ?",
        )
        .bind(account_id)
        .bind(uidl)
        .fetch_optional(&self.pool)
        .await?;
        Ok(matches!(row.as_deref(), Some("done")))
    }

    pub async fn is_done_by_sha256(&self, account_id: &str, sha256: &str) -> Result<bool> {
        let row = sqlx::query_scalar::<_, String>(
            "SELECT status FROM processed WHERE account_id = ? AND sha256 = ?",
        )
        .bind(account_id)
        .bind(sha256)
        .fetch_optional(&self.pool)
        .await?;
        Ok(matches!(row.as_deref(), Some("done")))
    }

    pub async fn mark_pending(&self, account_id: &str, uidl: &str, sha256: &str) -> Result<()> {
        let now = now_ts();
        sqlx::query(
            r#"
            INSERT INTO processed (account_id, uidl, sha256, status, gmail_msg_id, created_at, updated_at)
            VALUES (?, ?, ?, 'pending', NULL, ?, ?)
            ON CONFLICT(account_id, uidl)
            DO UPDATE SET sha256 = excluded.sha256,
                          status = 'pending',
                          updated_at = excluded.updated_at
            "#,
        )
        .bind(account_id)
        .bind(uidl)
        .bind(sha256)
        .bind(now)
        .bind(now)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn mark_done(
        &self,
        account_id: &str,
        uidl: &str,
        sha256: &str,
        gmail_msg_id: &str,
    ) -> Result<()> {
        let now = now_ts();
        sqlx::query(
            r#"
            INSERT INTO processed (account_id, uidl, sha256, status, gmail_msg_id, created_at, updated_at)
            VALUES (?, ?, ?, 'done', ?, ?, ?)
            ON CONFLICT(account_id, uidl)
            DO UPDATE SET sha256 = excluded.sha256,
                          status = 'done',
                          gmail_msg_id = excluded.gmail_msg_id,
                          updated_at = excluded.updated_at
            "#,
        )
        .bind(account_id)
        .bind(uidl)
        .bind(sha256)
        .bind(gmail_msg_id)
        .bind(now)
        .bind(now)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn mark_done_without_gmail(
        &self,
        account_id: &str,
        uidl: &str,
        sha256: &str,
    ) -> Result<()> {
        let now = now_ts();
        sqlx::query(
            r#"
            INSERT INTO processed (account_id, uidl, sha256, status, gmail_msg_id, created_at, updated_at)
            VALUES (?, ?, ?, 'done', NULL, ?, ?)
            ON CONFLICT(account_id, uidl)
            DO UPDATE SET sha256 = excluded.sha256,
                          status = 'done',
                          updated_at = excluded.updated_at
            "#,
        )
        .bind(account_id)
        .bind(uidl)
        .bind(sha256)
        .bind(now)
        .bind(now)
        .execute(&self.pool)
        .await?;
        Ok(())
    }
}

fn now_ts() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::StateStore;
    use tempfile::tempdir;

    #[tokio::test]
    async fn pending_to_done() {
        let dir = tempdir().unwrap();
        let db_path = dir.path().join("state.db");
        let store = StateStore::new(&db_path).await.unwrap();
        store.init().await.unwrap();

        store
            .mark_pending("acc", "uidl1", "sha1")
            .await
            .unwrap();
        assert!(!store.is_done_by_uidl("acc", "uidl1").await.unwrap());

        store
            .mark_done("acc", "uidl1", "sha1", "g1")
            .await
            .unwrap();
        assert!(store.is_done_by_uidl("acc", "uidl1").await.unwrap());
    }

    #[tokio::test]
    async fn dedup_by_uidl_and_sha() {
        let dir = tempdir().unwrap();
        let db_path = dir.path().join("state.db");
        let store = StateStore::new(&db_path).await.unwrap();
        store.init().await.unwrap();

        store
            .mark_done("acc", "uidl1", "sha1", "g1")
            .await
            .unwrap();
        assert!(store.is_done_by_uidl("acc", "uidl1").await.unwrap());
        assert!(store.is_done_by_sha256("acc", "sha1").await.unwrap());
    }
}
