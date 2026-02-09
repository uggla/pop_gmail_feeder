use crate::config::ResolvedPop3Account;
use anyhow::{anyhow, Result};
use native_tls::{TlsConnector as NativeTlsConnector};
use secrecy::ExposeSecret;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio_native_tls::TlsConnector;
use tracing::debug;

#[derive(Debug, Clone)]
pub struct Pop3Message {
    pub msg_num: u32,
    pub uidl: String,
}

pub struct Pop3Session {
    inner: Pop3SessionKind,
}

enum Pop3SessionKind {
    Plain(Pop3SessionInner<TcpStream>),
    Tls(Pop3SessionInner<tokio_native_tls::TlsStream<TcpStream>>),
}

struct Pop3SessionInner<S> {
    reader: BufReader<S>,
}

impl Pop3Session {
    pub async fn connect(
        account: &ResolvedPop3Account,
        use_tls: bool,
        insecure_tls: bool,
    ) -> Result<Self> {
        let addr = format!("{}:{}", account.host, account.port);
        let stream = TcpStream::connect(addr).await?;

        let mut session = if use_tls {
            let mut builder = NativeTlsConnector::builder();
            let connector = if insecure_tls {
                builder.danger_accept_invalid_certs(true).build()?
            } else {
                builder.build()?
            };

            let connector = TlsConnector::from(connector);
            let tls_stream = connector.connect(&account.host, stream).await?;
            Pop3Session {
                inner: Pop3SessionKind::Tls(Pop3SessionInner {
                    reader: BufReader::new(tls_stream),
                }),
            }
        } else {
            Pop3Session {
                inner: Pop3SessionKind::Plain(Pop3SessionInner {
                    reader: BufReader::new(stream),
                }),
            }
        };

        let greet = session.read_line().await?;
        if !greet.starts_with("+OK") {
            return Err(anyhow!("pop3 greet failed: {}", greet));
        }

        session
            .command(&format!("USER {}", account.username))
            .await?;
        session
            .command(&format!("PASS {}", account.password.expose_secret()))
            .await?;

        Ok(session)
    }

    pub async fn uidl(&mut self) -> Result<Vec<Pop3Message>> {
        self.command("UIDL").await?;
        let lines = self.read_multiline().await?;
        let mut out = Vec::new();
        for line in lines {
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let mut parts = trimmed.split_whitespace();
            let msg_num = parts
                .next()
                .ok_or_else(|| anyhow!("invalid uidl line"))?;
            let uidl = parts
                .next()
                .ok_or_else(|| anyhow!("invalid uidl line"))?;
            out.push(Pop3Message {
                msg_num: msg_num.parse::<u32>()?,
                uidl: uidl.to_string(),
            });
        }
        Ok(out)
    }

    pub async fn retr(&mut self, msg_num: u32) -> Result<Vec<u8>> {
        self.command(&format!("RETR {}", msg_num)).await?;
        let raw = self.read_multiline_raw().await?;
        Ok(raw)
    }

    pub async fn dele(&mut self, msg_num: u32) -> Result<()> {
        self.command(&format!("DELE {}", msg_num)).await?;
        Ok(())
    }

    pub async fn quit(&mut self) -> Result<()> {
        self.command("QUIT").await?;
        Ok(())
    }

    async fn command(&mut self, cmd: &str) -> Result<()> {
        if cmd.starts_with("PASS ") {
            debug!(command = "PASS <redacted>", "pop3 command");
        } else {
            debug!(command = %cmd, "pop3 command");
        }
        self.write_line(cmd).await?;
        let line = self.read_line().await?;
        if !line.starts_with("+OK") {
            return Err(anyhow!("pop3 error: {}", line));
        }
        Ok(())
    }

    async fn write_line(&mut self, line: &str) -> Result<()> {
        match &mut self.inner {
            Pop3SessionKind::Plain(inner) => inner.write_line(line).await,
            Pop3SessionKind::Tls(inner) => inner.write_line(line).await,
        }
    }

    async fn read_line(&mut self) -> Result<String> {
        match &mut self.inner {
            Pop3SessionKind::Plain(inner) => inner.read_line().await,
            Pop3SessionKind::Tls(inner) => inner.read_line().await,
        }
    }

    async fn read_multiline(&mut self) -> Result<Vec<String>> {
        match &mut self.inner {
            Pop3SessionKind::Plain(inner) => inner.read_multiline().await,
            Pop3SessionKind::Tls(inner) => inner.read_multiline().await,
        }
    }

    async fn read_multiline_raw(&mut self) -> Result<Vec<u8>> {
        match &mut self.inner {
            Pop3SessionKind::Plain(inner) => inner.read_multiline_raw().await,
            Pop3SessionKind::Tls(inner) => inner.read_multiline_raw().await,
        }
    }
}

impl<S> Pop3SessionInner<S>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    async fn write_line(&mut self, line: &str) -> Result<()> {
        let stream = self.reader.get_mut();
        stream.write_all(line.as_bytes()).await?;
        stream.write_all(b"\r\n").await?;
        stream.flush().await?;
        Ok(())
    }

    async fn read_line(&mut self) -> Result<String> {
        let mut line = String::new();
        let n = self.reader.read_line(&mut line).await?;
        if n == 0 {
            return Err(anyhow!("pop3 connection closed"));
        }
        let line = line.trim_end_matches(['\r', '\n']).to_string();
        Ok(line)
    }

    async fn read_multiline(&mut self) -> Result<Vec<String>> {
        let mut out = Vec::new();
        loop {
            let mut line = String::new();
            let n = self.reader.read_line(&mut line).await?;
            if n == 0 {
                return Err(anyhow!("pop3 connection closed"));
            }
            let trimmed = line.trim_end_matches(['\r', '\n']);
            if trimmed == "." {
                break;
            }
            if trimmed.starts_with("..") {
                out.push(trimmed[1..].to_string());
            } else {
                out.push(trimmed.to_string());
            }
        }
        Ok(out)
    }

    async fn read_multiline_raw(&mut self) -> Result<Vec<u8>> {
        let mut out = Vec::new();
        loop {
            let mut buf = Vec::new();
            let n = self.reader.read_until(b'\n', &mut buf).await?;
            if n == 0 {
                return Err(anyhow!("pop3 connection closed"));
            }
            if buf == b".\r\n" || buf == b".\n" {
                break;
            }
            if buf.starts_with(b"..") {
                buf.remove(0);
            }
            out.extend_from_slice(&buf);
        }
        Ok(out)
    }
}
