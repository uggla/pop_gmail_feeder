# free-pop3-to-gmail

Rust service that polls multiple Free POP3 accounts, imports messages into Gmail via `users.messages.import`, adds a label, and deletes on POP3 only after full success. Idempotence is enforced with SQLite + SQLx using UIDL and SHA-256 deduplication.

## Prerequisites

- Rust stable
- Free POP3 accounts enabled
- Gmail OAuth (`client_secret.json` + `token.json`)

## Configuration

- `config/config.toml` (example in `config/config.example.toml`)
- `.env` (example in `.env.example`)
- `secrets/client_secret.json` (example in `secrets/client_secret.json.example`)

Load order:

1. `dotenvy::dotenv()` (does not overwrite existing vars)
2. `config/config.toml` (path configurable via `APP__CONFIG_PATH`)
3. overrides via env vars `APP__...` (separator `__`)
4. POP3 secrets via `std::env::var` -> `SecretString`

### Example `.env`

```bash
POP_PASS_RENE=...
POP_PASS_ASSO=...
RUST_LOG=info
```

### Example `client_secret.json`

```json
{
  "installed": {
    "client_id": "YOUR_CLIENT_ID.apps.googleusercontent.com",
    "project_id": "your-project-id",
    "auth_uri": "https://accounts.google.com/o/oauth2/auth",
    "token_uri": "https://oauth2.googleapis.com/token",
    "auth_provider_x509_cert_url": "https://www.googleapis.com/oauth2/v1/certs",
    "client_secret": "YOUR_CLIENT_SECRET",
    "redirect_uris": [
      "http://localhost"
    ]
  }
}
```

### Startup validation

- `pop3.accounts` not empty
- unique `account.id`
- `password_env` present for each account
- OAuth files present

## Run locally

```bash
cargo run
```

## systemd

Files are in `systemd/`:

- `free-pop3-to-gmail.service`
- `free-pop3-to-gmail.timer`
- `free-pop3-to-gmail.env.example`

Recommended setup (timer + run-once):

1. Copy the binary and config folder to `/opt/free-pop3-to-gmail`
2. Copy `systemd/free-pop3-to-gmail.env.example` to `/opt/free-pop3-to-gmail/systemd/free-pop3-to-gmail.env`
3. Install the service and timer:

```bash
sudo cp systemd/free-pop3-to-gmail.service /etc/systemd/system/
sudo cp systemd/free-pop3-to-gmail.timer /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now free-pop3-to-gmail.timer
```

## Tests

```bash
cargo test
```

### Manual test

- Run a single execution via `cargo run`
- Verify: messages imported, label applied, POP3 deletion only after full success

## Notes

- The Gmail label is created automatically if it does not exist, using `label_name/account_id`.
- `internalDateSource=dateHeader` is used to preserve the original date.
- Useful options (for tests):
- `gmail.base_url` to point to a mock
- `pop3.use_tls=false` for a non-TLS test POP3 server
- `pop3.insecure_tls=true` to accept invalid certificates
