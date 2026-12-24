//! The running server the client subcommands (`query`, `import`, `status`)
//! talk to over its HTTP API: `--server` and `--timeout`, shared by all
//! three.

use std::time::Duration;

/// How long connecting to the server may take.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// The running server a client subcommand talks to.
#[derive(clap::Args, Debug, Clone, PartialEq, Eq)]
pub struct ServerConnection {
    /// The server's base URL (its `--listen` address).
    #[arg(long, default_value = "http://localhost:8088", help_heading = "Server")]
    pub server: String,
    /// Seconds one request may take, from sending it to reading the whole
    /// response (connecting may take 5 of them).
    #[arg(long, default_value_t = 30, help_heading = "Server")]
    pub timeout: u64,
}

impl ServerConnection {
    /// The URL of `path` (starting with `/`) on the server.
    pub fn url(&self, path: &str) -> String {
        format!("{}{path}", self.server.trim_end_matches('/'))
    }

    /// An HTTP client with the connect and request timeouts.
    pub fn client(&self) -> anyhow::Result<reqwest::Client> {
        Ok(reqwest::Client::builder()
            .connect_timeout(CONNECT_TIMEOUT)
            .timeout(Duration::from_secs(self.timeout))
            .build()?)
    }

    /// `error`, from a request to `path`, as a message: one that asks
    /// whether a server listens there when it could not connect.
    pub fn request_error(&self, path: &str, error: reqwest::Error) -> anyhow::Error {
        if error.is_connect() {
            anyhow::anyhow!(
                "cannot connect to {}: is a server listening at {}? ({error})",
                self.url(path),
                self.server
            )
        } else if error.is_timeout() {
            anyhow::anyhow!(
                "{} did not answer within --timeout {} s ({error})",
                self.url(path),
                self.timeout
            )
        } else {
            anyhow::anyhow!("{}: {error}", self.url(path))
        }
    }

    /// GETs `path` and returns its body; `Err` unless the server answers
    /// 2xx.
    pub async fn get_text(&self, client: &reqwest::Client, path: &str) -> anyhow::Result<String> {
        let response = client
            .get(self.url(path))
            .send()
            .await
            .map_err(|error| self.request_error(path, error))?;
        let status = response.status();
        let body = response
            .text()
            .await
            .map_err(|error| self.request_error(path, error))?;
        if !status.is_success() {
            anyhow::bail!("{path}: the server answered {status}: {}", body.trim_end());
        }
        Ok(body)
    }
}
