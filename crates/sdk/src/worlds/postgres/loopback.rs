//! The wait for an app on this machine to accept connections, before the
//! World posts deliveries to it, as world-postgres's `loopback-target.ts`
//! waits.

use std::time::Duration;

use tokio::net::TcpStream;
use tokio::time::Instant;

/// How long the wait goes on before it warns that no worker has started.
const WARN_AFTER: Duration = Duration::from_secs(5);

const POLL_INTERVAL: Duration = Duration::from_millis(50);
const CONNECT_TIMEOUT: Duration = Duration::from_millis(200);

/// An address of this machine.
#[derive(Debug, PartialEq)]
pub(super) struct Target {
    hosts: &'static [&'static str],
    port: u16,
}

impl Target {
    /// The target of `base_url`, or `None` when its host is not this machine.
    pub(super) fn of(base_url: &str) -> Option<Self> {
        let url = reqwest::Url::parse(base_url).ok()?;
        let hosts: &[&str] = match url.host_str()? {
            "localhost" => &["127.0.0.1", "::1"],
            "127.0.0.1" => &["127.0.0.1"],
            "[::1]" => &["::1"],
            _ => return None,
        };
        Some(Target {
            hosts,
            port: url.port_or_known_default()?,
        })
    }

    async fn accepts(&self) -> bool {
        for host in self.hosts {
            let connect = TcpStream::connect((*host, self.port));
            if let Ok(Ok(_)) = tokio::time::timeout(CONNECT_TIMEOUT, connect).await {
                return true;
            }
        }
        false
    }

    /// Waits until the target accepts a connection.
    pub(super) async fn wait(&self) {
        let started = Instant::now();
        let mut warned = false;
        while !self.accepts().await {
            if !warned && started.elapsed() >= WARN_AFTER {
                warned = true;
                tracing::warn!(
                    "[world-postgres] Waiting for port {} to accept connections; nothing has answered on {} for {}s. Workers will not start, and no job will run, until it does. If the app listens on another port, set base_url or WORKFLOW_LOCAL_BASE_URL to the app's base URL.",
                    self.port,
                    self.hosts.join(" or "),
                    WARN_AFTER.as_secs()
                );
            }
            tokio::time::sleep(POLL_INTERVAL).await;
        }
        if warned {
            tracing::info!(
                "[world-postgres] Port {} accepted a connection after {:.1}s; starting workers.",
                self.port,
                started.elapsed().as_secs_f64()
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_this_machines_addresses_are_waited_for() {
        let port = |url| Target::of(url).map(|target| target.port);
        assert_eq!(port("http://localhost:3000/app"), Some(3000));
        assert_eq!(port("http://127.0.0.1"), Some(80));
        assert_eq!(port("https://[::1]"), Some(443));
        assert_eq!(port("https://app.example.com"), None);
        assert_eq!(port("http://10.0.0.1:3000"), None);
    }
}
