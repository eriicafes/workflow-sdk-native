//! An app's URLs: its public URL, which webhook URLs and a workflow's
//! metadata are made under, and the base URL the Local and Postgres Worlds
//! post deliveries under.

use crate::Error;

/// The public URL of a World that names none: `https://` and `VERCEL_URL` on
/// Vercel, and otherwise `http://localhost:` and `PORT`, or port 3000 when it
/// is unset.
pub fn default_public_url() -> String {
    match std::env::var("VERCEL_URL") {
        Ok(host) if !host.is_empty() => format!("https://{host}"),
        _ => localhost_url(),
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
    match configured.filter(|url| !url.is_empty()) {
        Some(url) => normalize_base_url(url),
        None => Ok(default_public_url()),
    }
}

/// The base URL deliveries are posted under: the one a World's configuration
/// names, or `WORKFLOW_LOCAL_BASE_URL`.
#[cfg(any(feature = "local", feature = "postgres"))]
pub(crate) fn delivery_base_url(configured: Option<&str>) -> Result<Option<String>, Error> {
    if let Some(url) = configured.filter(|url| !url.is_empty()) {
        return normalize_base_url(url).map(Some);
    }
    super::env::var("WORKFLOW_LOCAL_BASE_URL")
        .map(|url| {
            normalize_base_url(&url)
                .map_err(|error| Error::new(format!("WORKFLOW_LOCAL_BASE_URL: {error}")))
        })
        .transpose()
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
