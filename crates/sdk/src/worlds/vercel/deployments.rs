//! The latest deployment, as `@workflow/world-vercel`'s
//! `resolveLatestDeploymentId` resolves it: the newest ready deployment in the
//! same environment as a source deployment, the same production target or
//! the same git branch for a preview. Outside a deployment, the source is the
//! newest ready deployment of a project in an environment.

use workflow_sdk_rs_protocol::world::WorldError;

use super::backend::{Method, Request, Response, component, form};
use super::errors;

/// The request of the latest deployment for `deployment_id`:
/// `GET {api_url}/v1/workflow/resolve-latest-deployment/{deployment_id}`,
/// scoped to `team_id` when given and authorized by `token`, the
/// deployment's OIDC token in a deployment, since Vercel answers for the team
/// the token resolves to.
pub fn latest_deployment_request(
    api_url: &str,
    token: Option<&str>,
    deployment_id: &str,
    team_id: Option<&str>,
) -> Request {
    let mut url = format!(
        "{}/v1/workflow/resolve-latest-deployment/{}",
        api_root(api_url),
        component(deployment_id)
    );
    if let Some(team) = team_id.filter(|team| !team.is_empty()) {
        url.push_str(&format!("?teamId={}", form(team)));
    }
    get(url, token)
}

/// Reads the answer to a [`latest_deployment_request`]: `{ id: string }`.
/// A 404 more often means the request resolved to a team that does not own
/// the deployment than that it is gone, and its error says so.
pub fn read_latest_deployment(
    response: &Response,
    deployment_id: &str,
) -> Result<String, WorldError> {
    if !(200..300).contains(&response.status) {
        let hint = if response.status == 404 {
            ". The deployment exists but was not visible to the identity this request \
             authenticated as, which means the request resolved to a different team. Set \
             the World's team ID to scope it explicitly."
        } else {
            ""
        };
        return Err(errors::world_error(
            "HTTP_ERROR",
            format!(
                "Failed to resolve latest deployment for {deployment_id}: HTTP {}{}{hint}",
                response.status,
                body_suffix(response)
            ),
        ));
    }
    let body: serde_json::Value = serde_json::from_slice(&response.body).unwrap_or_default();
    match body.get("id").and_then(|id| id.as_str()) {
        Some(id) if !id.is_empty() => Ok(id.to_owned()),
        _ => Err(errors::world_error(
            "PARSE_ERROR",
            "Invalid response from Vercel API: expected { id: string }".into(),
        )),
    }
}

/// The request of the newest ready deployment of `project_id` in
/// `environment`, `production` when empty, on `git_branch` for a preview:
/// `GET {api_url}/v6/deployments`. It stands in for the source deployment
/// outside a deployment. A preview without a branch has no predictable
/// source, and is an error.
pub fn source_deployment_request(
    api_url: &str,
    token: Option<&str>,
    project_id: &str,
    environment: &str,
    git_branch: Option<&str>,
    team_id: Option<&str>,
) -> Result<Request, WorldError> {
    let environment = if environment.is_empty() {
        "production"
    } else {
        environment
    };
    let branch = git_branch.filter(|branch| !branch.is_empty());
    if environment == "preview" && branch.is_none() {
        return Err(errors::invalid(
            "Cannot resolve the latest preview deployment outside a deployment without a git \
             branch. Set the World's git branch, or pass a concrete deployment ID."
                .into(),
        ));
    }
    let mut url = format!(
        "{}/v6/deployments?projectId={}&target={}&limit=1&state=READY",
        api_root(api_url),
        form(project_id),
        form(environment)
    );
    if environment == "preview"
        && let Some(branch) = branch
    {
        url.push_str(&format!("&branch={}", form(branch)));
    }
    if let Some(team) = team_id.filter(|team| !team.is_empty()) {
        url.push_str(&format!("&teamId={}", form(team)));
    }
    Ok(get(url, token))
}

/// Reads the answer to a [`source_deployment_request`]:
/// `{ deployments: [{ uid }] }`, the first deployment's ID.
pub fn read_source_deployment(response: &Response, project_id: &str) -> Result<String, WorldError> {
    if !(200..300).contains(&response.status) {
        return Err(errors::world_error(
            "HTTP_ERROR",
            format!(
                "Failed to list deployments of project {project_id}: HTTP {}{}",
                response.status,
                body_suffix(response)
            ),
        ));
    }
    let body: serde_json::Value = serde_json::from_slice(&response.body).unwrap_or_default();
    let Some(deployments) = body.get("deployments").and_then(|list| list.as_array()) else {
        return Err(errors::world_error(
            "PARSE_ERROR",
            "Invalid response from Vercel API: expected { deployments: { uid: string }[] }".into(),
        ));
    };
    match deployments
        .first()
        .and_then(|deployment| deployment.get("uid"))
        .and_then(|uid| uid.as_str())
    {
        Some(uid) => Ok(uid.to_owned()),
        None => Err(errors::world_error(
            "NOT_FOUND",
            format!(
                "Cannot resolve the latest deployment: project {project_id} has no READY deployments"
            ),
        )),
    }
}

fn api_root(api_url: &str) -> &str {
    if api_url.is_empty() {
        super::storage::DEFAULT_API_URL
    } else {
        api_url.trim_end_matches('/')
    }
}

fn get(url: String, token: Option<&str>) -> Request {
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

fn body_suffix(response: &Response) -> String {
    let body = String::from_utf8_lossy(&response.body);
    if body.is_empty() {
        String::new()
    } else {
        format!(" — {body}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn response(status: u16, body: &str) -> Response {
        Response {
            status,
            headers: Vec::new(),
            body: body.as_bytes().to_vec(),
        }
    }

    #[test]
    fn requests_the_latest_deployment() {
        let request = latest_deployment_request("", Some("oidc"), "dpl_1", Some("team_1"));
        assert_eq!(
            request.url,
            "https://api.vercel.com/v1/workflow/resolve-latest-deployment/dpl_1?teamId=team_1"
        );
        assert_eq!(
            request.headers,
            vec![("Authorization".to_owned(), "Bearer oidc".to_owned())]
        );
        assert_eq!(
            read_latest_deployment(&response(200, r#"{"id":"dpl_2"}"#), "dpl_1").unwrap(),
            "dpl_2"
        );
        assert!(read_latest_deployment(&response(200, "{}"), "dpl_1").is_err());
        let missing = read_latest_deployment(&response(404, "not found"), "dpl_1").unwrap_err();
        assert!(missing.message.contains("team ID"), "{}", missing.message);
    }

    #[test]
    fn requests_the_source_deployment() {
        let request = source_deployment_request(
            "https://api.test/",
            None,
            "prj_1",
            "preview",
            Some("main"),
            None,
        )
        .unwrap();
        assert_eq!(
            request.url,
            "https://api.test/v6/deployments?projectId=prj_1&target=preview&limit=1&state=READY&branch=main"
        );
        assert!(source_deployment_request("", None, "prj_1", "preview", None, None).is_err());
        let production =
            source_deployment_request("", Some("t"), "prj_1", "", Some("main"), Some("team_1"))
                .unwrap();
        assert_eq!(
            production.url,
            "https://api.vercel.com/v6/deployments?projectId=prj_1&target=production&limit=1&state=READY&teamId=team_1"
        );
        assert_eq!(
            read_source_deployment(
                &response(200, r#"{"deployments":[{"uid":"dpl_9"}]}"#),
                "prj_1"
            )
            .unwrap(),
            "dpl_9"
        );
        assert!(read_source_deployment(&response(200, r#"{"deployments":[]}"#), "prj_1").is_err());
        assert!(read_source_deployment(&response(500, ""), "prj_1").is_err());
    }
}
