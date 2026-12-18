//! Run encryption keys, as `@workflow/world-vercel` resolves them
//! (`getEncryptionKeyForRun`). Inside a deployment a run of that deployment
//! has its key derived from the deployment's key (`VERCEL_DEPLOYMENT_KEY`);
//! any other run's key is fetched from Vercel's API.

use hkdf::Hkdf;
use sha2::Sha256;
use workflow_native_protocol::time::Timestamp;
use workflow_native_protocol::world::WorldError;

use crate::{Method, Request, Response, component, errors, form};

/// Derives a run's key from its deployment's 32-byte key: HKDF-SHA256 with
/// a zero salt and `"{project_id}|{run_id}"` as its info, as `deriveRunKey`
/// does.
pub fn derive_run_key(deployment_key: &[u8; 32], project_id: &str, run_id: &str) -> [u8; 32] {
    let hkdf = Hkdf::<Sha256>::new(Some(&[0u8; 32]), deployment_key);
    let mut key = [0u8; 32];
    hkdf.expand(format!("{project_id}|{run_id}").as_bytes(), &mut key)
        .expect("32 bytes is a valid HKDF-SHA256 length");
    key
}

/// The request of a run's key from Vercel's API (`fetchRunKey`):
/// `GET {api_url}/v1/workflow/run-key/{deployment_id}`, authorized by
/// `token` (a Vercel token or the deployment's OIDC token).
pub fn run_key_request(
    api_url: &str,
    token: Option<&str>,
    deployment_id: &str,
    project_id: &str,
    team_id: Option<&str>,
    run_id: &str,
) -> Request {
    let api_url = if api_url.is_empty() {
        crate::DEFAULT_API_URL
    } else {
        api_url.trim_end_matches('/')
    };
    let mut url = format!(
        "{api_url}/v1/workflow/run-key/{}?projectId={}&runId={}",
        component(deployment_id),
        form(project_id),
        form(run_id)
    );
    if let Some(team) = team_id.filter(|team| !team.is_empty()) {
        url.push_str(&format!("&teamId={}", form(team)));
    }
    let mut headers = Vec::new();
    if let Some(token) = token.filter(|token| !token.is_empty()) {
        headers.push(("Authorization".into(), format!("Bearer {token}")));
    }
    Request {
        method: Method::Get,
        url,
        headers,
        body: Vec::new(),
    }
}

/// Reads the answer to a [`run_key_request`]: `{ key: base64 | null }`,
/// `None` when the run has no key.
pub fn read_run_key(response: &Response, now: Timestamp) -> Result<Option<Vec<u8>>, WorldError> {
    if !(200..300).contains(&response.status) {
        return Err(errors::refusal(response, "GET /v1/workflow/run-key", now).error);
    }
    let invalid = |detail: &str| {
        errors::world_error(
            "PARSE_ERROR",
            format!(
                "Invalid response from Vercel API: expected {{ key: string | null }}: {detail}"
            ),
        )
    };
    let body: serde_json::Value =
        serde_json::from_slice(&response.body).map_err(|error| invalid(&error.to_string()))?;
    match body.get("key") {
        Some(serde_json::Value::Null) => Ok(None),
        Some(serde_json::Value::String(key)) => base64(key)
            .map(Some)
            .ok_or_else(|| invalid("key is not base64")),
        _ => Err(invalid("no key")),
    }
}

/// Decodes base64, padded or not, as `Buffer.from(_, 'base64')`.
fn base64(text: &str) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity(text.len() / 4 * 3);
    let mut buffer = 0u32;
    let mut bits = 0;
    for byte in text
        .bytes()
        .filter(|byte| *byte != b'=' && !byte.is_ascii_whitespace())
    {
        let value = match byte {
            b'A'..=b'Z' => byte - b'A',
            b'a'..=b'z' => byte - b'a' + 26,
            b'0'..=b'9' => byte - b'0' + 52,
            b'+' | b'-' => 62,
            b'/' | b'_' => 63,
            _ => return None,
        };
        buffer = (buffer << 6) | u32::from(value);
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((buffer >> bits) as u8);
        }
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn derives_as_webcrypto_hkdf() {
        // RFC 5869's HKDF-SHA256 over the SDK's inputs, checked against
        // node:crypto's hkdfSync('sha256', key, Buffer.alloc(32), info, 32).
        let key = derive_run_key(&[7u8; 32], "prj_1", "wrun_1");
        let mut hex = String::new();
        for byte in key {
            hex.push_str(&format!("{byte:02x}"));
        }
        assert_eq!(
            hex,
            "08f6d2ad2722f26fadb6fac93af3ad1d4ded76df4fd086d32ade1280b552a68f"
        );
        assert_ne!(key, derive_run_key(&[7u8; 32], "prj_1", "wrun_2"));
    }

    #[test]
    fn reads_the_key() {
        let response = |body: &str| Response {
            status: 200,
            headers: Vec::new(),
            body: body.as_bytes().to_vec(),
        };
        assert_eq!(
            read_run_key(&response(r#"{"key":"AQID"}"#), Timestamp(0)).unwrap(),
            Some(vec![1, 2, 3])
        );
        assert_eq!(
            read_run_key(&response(r#"{"key":null}"#), Timestamp(0)).unwrap(),
            None
        );
        assert!(read_run_key(&response("{}"), Timestamp(0)).is_err());
    }

    #[test]
    fn requests_the_key() {
        let request = run_key_request("", Some("t"), "dpl_1", "prj 1", Some("team_1"), "wrun_1");
        assert_eq!(
            request.url,
            "https://api.vercel.com/v1/workflow/run-key/dpl_1?projectId=prj+1&runId=wrun_1&teamId=team_1"
        );
        assert_eq!(request.header("authorization"), Some("Bearer t"));
    }
}
