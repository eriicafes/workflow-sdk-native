//! An app's URLs: its public URL, which webhook URLs and a workflow's
//! metadata are made under, and the base URL the Local and Postgres Worlds
//! post deliveries under.

use crate::Error;

/// The public URL of a World that names none: `WORKFLOW_PUBLIC_URL` when it is
/// an absolute `http` or `https` URL, else `https://` and `VERCEL_URL` on
/// Vercel, and otherwise `http://localhost:` and `PORT`, or port 3000 when it
/// is unset.
pub fn default_public_url() -> String {
    if let Ok(Some(url)) = env_url(PUBLIC_URL_ENV) {
        return url;
    }
    match std::env::var("VERCEL_URL") {
        Ok(host) if !host.is_empty() => format!("https://{host}"),
        _ => localhost_url(),
    }
}

/// The variable that names the app's public URL.
const PUBLIC_URL_ENV: &str = "WORKFLOW_PUBLIC_URL";

/// The base URL a variable names, unless it is empty.
fn env_url(name: &str) -> Result<Option<String>, Error> {
    match std::env::var(name) {
        Ok(url) if !url.trim().is_empty() => normalize_base_url(url.trim())
            .map(Some)
            .map_err(|error| Error::new(format!("{name}: {error}"))),
        _ => Ok(None),
    }
}

/// The base URL a World's configuration names, or the variable `name`.
#[cfg(any(
    feature = "local",
    feature = "postgres",
    feature = "remote",
    feature = "vercel"
))]
fn configured_url(configured: Option<&str>, name: &str) -> Result<Option<String>, Error> {
    match configured.filter(|url| !url.is_empty()) {
        Some(url) => normalize_base_url(url).map(Some),
        None => env_url(name),
    }
}

/// `http://localhost:` and `PORT`, or port 3000 when it is unset.
pub(crate) fn localhost_url() -> String {
    let port = std::env::var("PORT")
        .ok()
        .filter(|port| !port.is_empty())
        .unwrap_or_else(|| "3000".to_owned());
    format!("http://localhost:{port}")
}

/// The public URL a World's configuration names, or [`default_public_url`]'s.
#[cfg(any(feature = "local", feature = "postgres"))]
pub(crate) fn public_url(configured: Option<&str>) -> Result<String, Error> {
    Ok(configured_public_url(configured)?.unwrap_or_else(default_public_url))
}

/// The public URL a World's configuration names, or `WORKFLOW_PUBLIC_URL`.
#[cfg(any(
    feature = "local",
    feature = "postgres",
    feature = "remote",
    feature = "vercel"
))]
pub(crate) fn configured_public_url(configured: Option<&str>) -> Result<Option<String>, Error> {
    configured_url(configured, PUBLIC_URL_ENV)
}

/// The base URL deliveries are posted under: the one a World's configuration
/// names, or `WORKFLOW_LOCAL_BASE_URL`.
#[cfg(any(feature = "local", feature = "postgres"))]
pub(crate) fn delivery_base_url(configured: Option<&str>) -> Result<Option<String>, Error> {
    configured_url(configured, "WORKFLOW_LOCAL_BASE_URL")
}

/// Checks a base URL, an absolute `http` or `https` URL with a host
/// and no user, query or fragment, and returns it without its trailing
/// slashes.
pub fn normalize_base_url(value: &str) -> Result<String, Error> {
    let invalid = || {
        Error::new(format!(
            "the base URL {value:?} is not an absolute HTTP URL without a query or fragment"
        ))
    };
    let rest = value
        .strip_prefix("https://")
        .or_else(|| value.strip_prefix("http://"))
        .ok_or_else(invalid)?;
    let host = rest.split('/').next().unwrap_or_default();
    if host.is_empty() || host.contains('@') || value.contains(['?', '#']) || value.contains(' ') {
        return Err(invalid());
    }
    Ok(value.trim_end_matches('/').to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn base_urls_are_normalized() {
        assert_eq!(
            normalize_base_url("https://app.example.com/base/").unwrap(),
            "https://app.example.com/base"
        );
        assert_eq!(
            normalize_base_url("http://localhost:3000").unwrap(),
            "http://localhost:3000"
        );
        for bad in [
            "app.example.com",
            "ftp://app.example.com",
            "https://",
            "https:///path",
            "https://user@app.example.com",
            "https://app.example.com/?q=1",
            "https://app.example.com/#top",
        ] {
            assert!(normalize_base_url(bad).is_err(), "{bad}");
        }
    }
}
