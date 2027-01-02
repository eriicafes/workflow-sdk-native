//! How the World connects: the settings of a Postgres URL, with the
//! environment variables and password file libpq reads, and TLS.
//!
//! `sslmode` means what it does to libpq: `prefer`, the default, and
//! `require` encrypt without checking the server's certificate, `verify-ca`
//! checks it, and `verify-full` its host name too.

use std::sync::Arc;
use std::time::Duration;

use deadpool_postgres::{Hook, HookError, Manager, ManagerConfig, Pool, RecyclingMethod};
use percent_encoding::percent_decode_str;
use rustls::client::WebPkiServerVerifier;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::CryptoProvider;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::{
    CertificateError, ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme,
};
use tokio_postgres::config::{Host, SslMode};
use tokio_postgres::tls::MakeTlsConnect;
use tokio_postgres::{Client, Socket};
use tokio_postgres_rustls::MakeRustlsConnect;

use super::queries::DatabaseError;

/// A pooled connection unused for this long is replaced: a server or a proxy
/// may have dropped it without a word.
const MAX_IDLE: Duration = Duration::from_secs(600);

/// The query parameters the driver takes as they are. Others, such as a
/// pooler's, are ignored.
const DRIVER_PARAMETERS: [&str; 17] = [
    "user",
    "password",
    "dbname",
    "host",
    "hostaddr",
    "port",
    "options",
    "application_name",
    "connect_timeout",
    "tcp_user_timeout",
    "keepalives",
    "keepalives_idle",
    "keepalives_interval",
    "keepalives_retries",
    "target_session_attrs",
    "channel_binding",
    "load_balance_hosts",
];

/// A connection's messages from the server.
pub(super) type Messages =
    tokio_postgres::Connection<Socket, <MakeRustlsConnect as MakeTlsConnect<Socket>>::Stream>;

/// Connects to one database.
#[derive(Clone)]
pub(super) struct Connector {
    config: tokio_postgres::Config,
    tls: MakeRustlsConnect,
}

impl Connector {
    /// The connector of a Postgres URL.
    pub(super) fn new(url: &str) -> Result<Self, String> {
        Self::with_env(url, &|name| {
            std::env::var(name).ok().filter(|value| !value.is_empty())
        })
    }

    fn with_env(url: &str, env: &dyn Fn(&str) -> Option<String>) -> Result<Self, String> {
        let (base, query) = url.split_once('?').unwrap_or((url, ""));
        let mut tls = Tls {
            mode: env("PGSSLMODE"),
            root_cert: env("PGSSLROOTCERT"),
            cert: env("PGSSLCERT"),
            key: env("PGSSLKEY"),
        };
        let mut kept = Vec::new();
        for pair in query.split('&').filter(|pair| !pair.is_empty()) {
            let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
            let field = match name {
                "sslmode" | "ssl-mode" => &mut tls.mode,
                "sslrootcert" | "ssl-root-cert" | "ssl-ca" => &mut tls.root_cert,
                "sslcert" | "ssl-cert" => &mut tls.cert,
                "sslkey" | "ssl-key" => &mut tls.key,
                name => {
                    if DRIVER_PARAMETERS.contains(&name) {
                        kept.push(pair);
                    }
                    continue;
                }
            };
            let value = percent_decode_str(value).decode_utf8_lossy();
            *field = Some(value.into_owned());
        }
        let url = match kept.is_empty() {
            true => base.to_owned(),
            false => format!("{base}?{}", kept.join("&")),
        };
        let mut config: tokio_postgres::Config = url
            .parse()
            .map_err(|error| DatabaseError::Query(error).to_string())?;
        if config.get_hosts().is_empty() && config.get_hostaddrs().is_empty() {
            config.host(env("PGHOST").unwrap_or_else(|| "localhost".into()));
            if config.get_ports().is_empty()
                && let Some(port) = env("PGPORT").and_then(|port| port.parse().ok())
            {
                config.port(port);
            }
        }
        for (set, name, apply) in [
            (
                config.get_user().is_some(),
                "PGUSER",
                tokio_postgres::Config::user as fn(&mut _, String) -> &mut _,
            ),
            (
                config.get_dbname().is_some(),
                "PGDATABASE",
                tokio_postgres::Config::dbname,
            ),
            (
                config.get_application_name().is_some(),
                "PGAPPNAME",
                tokio_postgres::Config::application_name,
            ),
            (
                config.get_options().is_some(),
                "PGOPTIONS",
                tokio_postgres::Config::options,
            ),
        ] {
            if !set && let Some(value) = env(name) {
                apply(&mut config, value);
            }
        }
        if config.get_password().is_none()
            && let Some(password) = env("PGPASSWORD").or_else(|| password_from_file(&config, env))
        {
            config.password(password);
        }
        let tls = tls.apply(&mut config)?;
        Ok(Connector { config, tls })
    }

    /// Opens one connection, whose messages the caller polls.
    pub(super) async fn connect(&self) -> Result<(Client, Messages), tokio_postgres::Error> {
        self.config.connect(self.tls.clone()).await
    }

    /// A pool of up to `size` connections.
    pub(super) fn pool(&self, size: u32) -> Result<Pool, String> {
        let manager = Manager::from_config(
            self.config.clone(),
            self.tls.clone(),
            ManagerConfig {
                recycling_method: RecyclingMethod::Fast,
            },
        );
        Pool::builder(manager)
            .max_size(size.max(1) as usize)
            .pre_recycle(Hook::sync_fn(|_, metrics| {
                if metrics.last_used() > MAX_IDLE {
                    return Err(HookError::message("the connection was idle for too long"));
                }
                Ok(())
            }))
            .build()
            .map_err(|error| error.to_string())
    }
}

/// The password of the connection in libpq's password file, `PGPASSFILE` or
/// `~/.pgpass`: lines of `host:port:database:user:password`, where `*`
/// matches anything.
fn password_from_file(
    config: &tokio_postgres::Config,
    env: &dyn Fn(&str) -> Option<String>,
) -> Option<String> {
    let path = env("PGPASSFILE").or_else(|| Some(format!("{}/.pgpass", env("HOME")?)))?;
    let text = std::fs::read_to_string(path).ok()?;
    let host = match config.get_hosts().first()? {
        Host::Tcp(host) => host.clone(),
        #[cfg(unix)]
        Host::Unix(_) => "localhost".into(),
    };
    let port = config.get_ports().first().copied().unwrap_or(5432);
    let user = config.get_user()?;
    let database = config.get_dbname().unwrap_or(user);
    let wanted = [host.as_str(), &port.to_string(), database, user];
    text.lines().find_map(|line| {
        if line.starts_with('#') {
            return None;
        }
        let fields = password_fields(line);
        let matches = fields.len() == 5
            && fields
                .iter()
                .zip(wanted)
                .all(|(field, wanted)| field == "*" || field == wanted);
        matches.then(|| fields[4].clone())
    })
}

/// The fields of a password file's line, in which a backslash escapes a
/// colon or a backslash.
fn password_fields(line: &str) -> Vec<String> {
    let mut fields = vec![String::new()];
    let mut chars = line.chars();
    while let Some(ch) = chars.next() {
        let ch = match ch {
            ':' if fields.len() < 5 => {
                fields.push(String::new());
                continue;
            }
            '\\' => chars.next().unwrap_or('\\'),
            ch => ch,
        };
        if let Some(field) = fields.last_mut() {
            field.push(ch);
        }
    }
    fields
}

/// A URL's TLS settings. A certificate or key is a file's path, or its PEM
/// text.
struct Tls {
    mode: Option<String>,
    root_cert: Option<String>,
    cert: Option<String>,
    key: Option<String>,
}

/// What a connection checks of the server's certificate.
#[derive(Debug)]
enum Check {
    Nothing,
    Authority(Arc<WebPkiServerVerifier>),
    Everything,
}

impl Tls {
    /// Sets the driver's TLS mode and makes its connector.
    fn apply(&self, config: &mut tokio_postgres::Config) -> Result<MakeRustlsConnect, String> {
        // The provider the crate's HTTP client uses. It is deprecated only for
        // its lack of post-quantum algorithms.
        #[allow(deprecated)]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let mode = self.mode.as_deref().unwrap_or("prefer").to_lowercase();
        config.ssl_mode(match mode.as_str() {
            "disable" | "allow" => SslMode::Disable,
            "prefer" => SslMode::Prefer,
            "require" | "verify-ca" | "verify-full" => SslMode::Require,
            _ => return Err(format!("unknown sslmode {mode:?}")),
        });
        let mut roots = RootCertStore {
            roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
        };
        if let Some(source) = &self.root_cert {
            for cert in certificates(source)? {
                roots
                    .add(cert)
                    .map_err(|error| format!("sslrootcert: {error}"))?;
            }
        }
        let roots = Arc::new(roots);
        let check = match mode.as_str() {
            "verify-full" => Check::Everything,
            "verify-ca" => Check::Authority(
                WebPkiServerVerifier::builder_with_provider(roots.clone(), provider.clone())
                    .build()
                    .map_err(|error| format!("sslrootcert: {error}"))?,
            ),
            _ => Check::Nothing,
        };
        let builder = ClientConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .map_err(|error| error.to_string())?;
        let builder = match check {
            Check::Everything => builder.with_root_certificates(roots),
            check => builder
                .dangerous()
                .with_custom_certificate_verifier(Arc::new(Verifier { check, provider })),
        };
        let config = match (&self.cert, &self.key) {
            (Some(cert), Some(key)) => {
                let key = if is_pem(key) {
                    PrivateKeyDer::from_pem_slice(key.as_bytes())
                } else {
                    PrivateKeyDer::from_pem_file(key)
                }
                .map_err(|error| format!("sslkey: {error}"))?;
                builder
                    .with_client_auth_cert(certificates(cert)?, key)
                    .map_err(|error| format!("sslcert: {error}"))?
            }
            (None, None) => builder.with_no_client_auth(),
            _ => return Err("sslcert and sslkey are set together".into()),
        };
        Ok(MakeRustlsConnect::new(config))
    }
}

fn is_pem(source: &str) -> bool {
    source.trim_start().starts_with("-----BEGIN")
}

/// The certificates of a PEM file, or of PEM text.
fn certificates(source: &str) -> Result<Vec<CertificateDer<'static>>, String> {
    let certificates = if is_pem(source) {
        CertificateDer::pem_slice_iter(source.as_bytes()).collect::<Result<Vec<_>, _>>()
    } else {
        CertificateDer::pem_file_iter(source).and_then(Iterator::collect)
    };
    certificates.map_err(|error| format!("reading the certificate {source:?}: {error}"))
}

/// Checks a server's certificate as far as an `sslmode` below `verify-full`
/// asks.
#[derive(Debug)]
struct Verifier {
    check: Check,
    provider: Arc<CryptoProvider>,
}

impl ServerCertVerifier for Verifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        let Check::Authority(verifier) = &self.check else {
            return Ok(ServerCertVerified::assertion());
        };
        // The name is checked last, once the rest holds.
        match verifier.verify_server_cert(
            end_entity,
            intermediates,
            server_name,
            ocsp_response,
            now,
        ) {
            Err(rustls::Error::InvalidCertificate(
                CertificateError::NotValidForName | CertificateError::NotValidForNameContext { .. },
            )) => Ok(ServerCertVerified::assertion()),
            result => result,
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        let algorithms = &self.provider.signature_verification_algorithms;
        rustls::crypto::verify_tls12_signature(message, cert, dss, algorithms)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        let algorithms = &self.provider.signature_verification_algorithms;
        rustls::crypto::verify_tls13_signature(message, cert, dss, algorithms)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}

#[cfg(test)]
#[path = "connection_tests.rs"]
mod tests;
