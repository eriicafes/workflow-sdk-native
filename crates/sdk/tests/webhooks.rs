//! Webhooks end to end on the test World: their URLs, the requests that
//! resume them, and their accepted, static and manual responses, through
//! `Client::resume_webhook` and the World's webhook handler.

// A client build compiles workflows without their code.
#![cfg(not(feature = "client"))]

use std::time::Duration;

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use workflow::devalue::{Headers, Response};
use workflow::webhook::{WEBHOOK_PATH, body_from_text, webhook_url};
mod support;

use support::AppendOnlyWorld;
use workflow::worlds::{HooksListInput, Storage, World};
use workflow::{
    HookOptions, Registry, RespondWith, WebhookOptions, WebhookRequest, create_hook_with,
    create_webhook, create_webhook_with, step, workflow,
};
use workflow_sdk_rs_core::protocol::ids::RunId;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Order {
    id: String,
    quantity: u32,
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct Received {
    url: String,
    method: String,
    request_url: String,
    tag: Option<String>,
    order: Order,
    manual: bool,
    refused: String,
}

/// Reads a request's JSON body, and tries to answer a webhook that does not
/// respond manually.
#[step]
async fn read_order(request: WebhookRequest) -> Result<(Order, String), workflow::Error> {
    let order = request.json::<Order>().await?;
    let refused = request.respond_with(Response::new(200)).await.unwrap_err();
    assert!(refused.is_fatal());
    Ok((order, refused.message().to_owned()))
}

#[workflow]
async fn receives_an_order() -> Result<Received, workflow::Error> {
    let webhook = create_webhook();
    let url = webhook.url().to_owned();
    let request = webhook.await?;
    // The body is the run's stream, which only steps read.
    let in_workflow = request.bytes().await.unwrap_err();
    assert!(in_workflow.is_fatal());
    let (order, refused) = read_order(request.clone()).await?;
    Ok(Received {
        url,
        method: request.method().to_owned(),
        request_url: request.url().to_owned(),
        tag: request.headers().get("x-tag"),
        order,
        manual: request.responds_manually(),
        refused,
    })
}

#[workflow]
async fn answers_statically() -> Result<String, workflow::Error> {
    let mut response = Response::new(201);
    response.headers.set("x-answer", "static");
    response.body = Some(body_from_text("created"));
    let webhook =
        create_webhook_with(WebhookOptions::new().respond_with(RespondWith::Response(response)));
    let request = webhook.await?;
    Ok(request.method().to_owned())
}

/// Answers a manual webhook's request with its body.
#[step]
async fn echo(request: WebhookRequest) -> Result<(), workflow::Error> {
    let text = request.text().await?;
    let mut response = Response::new(200);
    response.headers = Headers::from_iter([("content-type", "text/plain")]);
    response.body = Some(body_from_text(format!("echo: {text}")));
    request.respond_with(response.clone()).await?;
    // A second response, as a retried attempt sends, is ignored.
    request.respond_with(Response::new(500)).await
}

#[workflow]
async fn answers_manually() -> Result<u32, workflow::Error> {
    let mut webhook = create_webhook_with(WebhookOptions::new().respond_with(RespondWith::Manual));
    for _ in 0..2 {
        let request = webhook.next().await?;
        assert!(request.responds_manually());
        echo(request).await?;
    }
    webhook.dispose();
    Ok(2)
}

#[workflow]
async fn holds_a_plain_hook() -> Result<String, workflow::Error> {
    let hook = create_hook_with::<String>(HookOptions::new().token("plain:webhooks".to_owned()));
    hook.await
}

fn worker() -> AppendOnlyWorld {
    AppendOnlyWorld::new(Registry::registered())
}

/// Waits for the token of the run's first hook.
async fn token_of(world: &AppendOnlyWorld, run_id: &str) -> String {
    loop {
        let input = HooksListInput {
            run_id: Some(RunId(run_id.to_owned())),
            ..HooksListInput::default()
        };
        if let Some(hook) = world.hooks().list(input).await.unwrap().data.pop() {
            return hook.token;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn post(token: &str, body: &'static str) -> http::Request<Bytes> {
    http::Request::post(format!("/api{WEBHOOK_PATH}{token}?a=1"))
        .header("host", "app.example.com")
        .header("x-forwarded-proto", "https")
        .header("x-tag", "t1")
        .body(Bytes::from_static(body.as_bytes()))
        .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn webhooks_receive_requests_and_accept_them() {
    let world = worker();
    let run = workflow::start_on(&world, receives_an_order, ())
        .await
        .unwrap();
    let token = token_of(&world, run.run_id()).await;

    let response = workflow::with_world(
        world.clone(),
        workflow::resume_webhook(&token, post(&token, r#"{"id":"o1","quantity":2}"#)),
    )
    .await
    .unwrap();
    assert_eq!(response.status(), 202);
    assert!(response.body().is_empty());

    let received = run.return_value().await.unwrap();
    assert_eq!(received.url, webhook_url(&world.public_url(), &token));
    assert!(received.url.ends_with(&format!("{WEBHOOK_PATH}{token}")));
    assert_eq!(received.method, "POST");
    assert_eq!(
        received.request_url,
        format!("https://app.example.com/api{WEBHOOK_PATH}{token}?a=1")
    );
    assert_eq!(received.tag.as_deref(), Some("t1"));
    assert_eq!(
        received.order,
        Order {
            id: "o1".to_owned(),
            quantity: 2
        }
    );
    assert!(!received.manual);
    assert!(received.refused.contains("manual"), "{}", received.refused);

    // The run ended, so its webhook is gone.
    let gone = workflow::with_world(
        world.clone(),
        workflow::resume_webhook(&token, post(&token, "{}")),
    )
    .await
    .unwrap_err();
    assert_eq!(gone.name(), "HookNotFoundError");
}

#[tokio::test(flavor = "multi_thread")]
async fn webhooks_answer_with_their_static_response() {
    let world = worker();
    let run = workflow::start_on(&world, answers_statically, ())
        .await
        .unwrap();
    let token = token_of(&world, run.run_id()).await;

    // Through the World's webhook handler, as an app serves it.
    let handler = workflow::handlers::WebhookHandler::new(world.clone());
    let too_large = vec![b'x'; workflow::handlers::MAX_WEBHOOK_BODY + 1];
    let request = http::Request::post(format!("{WEBHOOK_PATH}{token}"))
        .body(Bytes::from(too_large))
        .unwrap();
    assert_eq!(handler.handle(request).await.status(), 413);
    let response = handler.handle(post(&token, "")).await;
    assert_eq!(response.status(), 201);
    assert_eq!(response.headers()["x-answer"], "static");
    assert_eq!(response.body().as_ref(), b"created");
    assert_eq!(run.return_value().await.unwrap(), "POST");
}

#[tokio::test(flavor = "multi_thread")]
async fn manual_webhooks_answer_with_the_response_a_step_sends() {
    let world = worker();
    let run = workflow::start_on(&world, answers_manually, ())
        .await
        .unwrap();
    let token = token_of(&world, run.run_id()).await;

    for body in ["one", "two"] {
        let response = workflow::with_world(
            world.clone(),
            workflow::resume_webhook(&token, post(&token, body)),
        )
        .await
        .unwrap();
        assert_eq!(response.status(), 200);
        assert_eq!(response.headers()["content-type"], "text/plain");
        assert_eq!(response.body().as_ref(), format!("echo: {body}").as_bytes());
    }
    assert_eq!(run.return_value().await.unwrap(), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn only_webhooks_are_resumed_by_requests() {
    let world = worker();
    let run = workflow::start_on(&world, holds_a_plain_hook, ())
        .await
        .unwrap();
    let token = token_of(&world, run.run_id()).await;
    assert_eq!(token, "plain:webhooks");

    let refused = workflow::with_world(
        world.clone(),
        workflow::resume_webhook(&token, post(&token, "{}")),
    )
    .await
    .unwrap_err();
    assert_eq!(refused.name(), "HookNotFoundError");
    assert_eq!(refused.message(), "Hook not found");
    let handler = workflow::handlers::WebhookHandler::new(world.clone());
    let response = handler.handle(post(&token, "{}")).await;
    assert_eq!(response.status(), 404);

    let missing = workflow::with_world(
        world.clone(),
        workflow::resume_webhook("tok_missing", post("tok_missing", "")),
    )
    .await
    .unwrap_err();
    assert_eq!(missing.name(), "HookNotFoundError");

    workflow::with_world(world.clone(), workflow::resume_hook(&token, "done"))
        .await
        .unwrap();
    assert_eq!(run.return_value().await.unwrap(), "done");
}
