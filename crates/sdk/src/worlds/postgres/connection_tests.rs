//! The settings of Postgres URLs.

use tokio_postgres::config::{Host, SslMode};

use super::Connector;

fn connector(url: &str, env: &[(&str, &str)]) -> Result<Connector, String> {
    Connector::with_env(url, &|name| {
        let set = env.iter().find(|(key, _)| *key == name);
        set.map(|(_, value)| (*value).to_owned())
    })
}

fn config(url: &str, env: &[(&str, &str)]) -> tokio_postgres::Config {
    connector(url, env).unwrap().config
}

fn host(config: &tokio_postgres::Config) -> &str {
    match &config.get_hosts()[0] {
        Host::Tcp(host) => host,
        host => panic!("unexpected {host:?}"),
    }
}

#[test]
fn a_url_keeps_its_settings_and_drops_a_poolers() {
    let config = config(
        "postgres://ada:p%40ss@db.example:6543/app?pgbouncer=true&application_name=flows&sslmode=require&connection_limit=1",
        &[
            ("PGUSER", "other"),
            ("PGPASSWORD", "other"),
            ("PGHOST", "other"),
            ("PGPORT", "1"),
            ("PGDATABASE", "other"),
            ("PGAPPNAME", "other"),
        ],
    );
    assert_eq!(host(&config), "db.example");
    assert_eq!(config.get_ports(), [6543]);
    assert_eq!(config.get_user(), Some("ada"));
    assert_eq!(config.get_password(), Some(&b"p@ss"[..]));
    assert_eq!(config.get_dbname(), Some("app"));
    assert_eq!(config.get_application_name(), Some("flows"));
    assert_eq!(config.get_ssl_mode(), SslMode::Require);
}

#[test]
fn the_environment_fills_what_a_url_leaves_out() {
    let config = config(
        "postgres://",
        &[
            ("PGUSER", "ada"),
            ("PGPASSWORD", "secret"),
            ("PGHOST", "db.example"),
            ("PGPORT", "6543"),
            ("PGDATABASE", "app"),
            ("PGAPPNAME", "flows"),
            ("PGOPTIONS", "-c search_path=a"),
            ("PGSSLMODE", "disable"),
        ],
    );
    assert_eq!(host(&config), "db.example");
    assert_eq!(config.get_ports(), [6543]);
    assert_eq!(config.get_user(), Some("ada"));
    assert_eq!(config.get_password(), Some(&b"secret"[..]));
    assert_eq!(config.get_dbname(), Some("app"));
    assert_eq!(config.get_application_name(), Some("flows"));
    assert_eq!(config.get_options(), Some("-c search_path=a"));
    assert_eq!(config.get_ssl_mode(), SslMode::Disable);
}

#[test]
fn the_password_file_names_a_connections_password() {
    let path = std::env::temp_dir().join(format!("workflow_pgpass_{}", std::process::id()));
    let lines = "# a comment\nother:*:*:ada:no\ndb.example:5432:app:ada:a\\:b\\\\c\n*:*:*:*:any\n";
    std::fs::write(&path, lines).unwrap();
    let env = [("PGPASSFILE", path.to_str().unwrap())];
    let password = |url: &str| {
        let config = config(url, &env);
        String::from_utf8(config.get_password().unwrap().to_vec()).unwrap()
    };
    assert_eq!(password("postgres://ada@db.example/app"), "a:b\\c");
    assert_eq!(password("postgres://bob@db.example/app"), "any");
    assert_eq!(password("postgres://ada:own@db.example/app"), "own");
    std::fs::remove_file(path).unwrap();
}

#[test]
fn sslmode_says_whether_to_encrypt() {
    let mode = |query: &str| {
        connector(&format!("postgres://ada@db.example/app{query}"), &[])
            .map(|connector| connector.config.get_ssl_mode())
    };
    for (query, expected) in [
        ("", SslMode::Prefer),
        ("?sslmode=disable", SslMode::Disable),
        ("?sslmode=allow", SslMode::Disable),
        ("?sslmode=prefer", SslMode::Prefer),
        ("?sslmode=require", SslMode::Require),
        ("?ssl-mode=VERIFY-CA", SslMode::Require),
        ("?sslmode=verify-full", SslMode::Require),
    ] {
        assert_eq!(mode(query), Ok(expected), "{query}");
    }
    assert!(mode("?sslmode=sometimes").is_err());
    assert!(mode("?sslcert=/cert.pem").is_err());
    assert!(mode("?sslrootcert=/missing.pem").is_err());
}
