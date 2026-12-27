//! Webhooks with each way to respond.

use serde_json::{Value, json};
use workflow::devalue::Response;
use workflow::webhook::body_from_text;
use workflow::{
    FatalError, RespondWith, WebhookOptions, WebhookRequest, create_webhook, create_webhook_with,
    step, workflow,
};

use super::{Result, fixtures, ms};

fixtures! {
    workflows: [parallelStepsThenWebhookWorkflow, webhookWorkflow],
    steps: [parallelHookRaceStep, readWebhookBody, sendWebhookResponse],
}

/// Reads a request's body, which only step code can: it is a stream.
#[step]
async fn readWebhookBody(request: WebhookRequest) -> Result<String> {
    request.text().await
}

#[step]
async fn sendWebhookResponse(request: WebhookRequest) -> Result<String> {
    let body = request.text().await?;
    let mut response = Response::new(200);
    response.body = Some(body_from_text("Hello from webhook!"));
    request.respond_with(response).await?;
    Ok(body)
}

#[workflow]
async fn webhookWorkflow() -> Result<Vec<Value>> {
    let mut default_response = create_webhook();
    let mut response = Response::new(402);
    response.body = Some(body_from_text("Hello from static response!"));
    let mut static_response =
        create_webhook_with(WebhookOptions::new().respond_with(RespondWith::Response(response)));
    let mut manual_response =
        create_webhook_with(WebhookOptions::new().respond_with(RespondWith::Manual));

    let received = |request: &WebhookRequest, body: String| json!({ "url": request.url(), "method": request.method(), "body": body });
    let mut payloads = Vec::new();
    for webhook in [&mut default_response, &mut static_response] {
        let request = webhook.next().await?;
        let body = readWebhookBody(request.clone()).await?;
        payloads.push(received(&request, body));
    }
    let request = manual_response.next().await?;
    let body = sendWebhookResponse(request.clone()).await?;
    payloads.push(received(&request, body));
    Ok(payloads)
}

#[step]
async fn parallelHookRaceStep(label: String) -> String {
    tokio::time::sleep(ms(50)).await;
    label
}

#[workflow]
async fn parallelStepsThenWebhookWorkflow(iterations: u32) -> Result<Vec<String>> {
    let mut tokens = Vec::new();
    for i in 0..iterations {
        workflow::join!(
            parallelHookRaceStep(format!("{i}-a")),
            parallelHookRaceStep(format!("{i}-b")),
        );
        let mut webhook = create_webhook();
        let token = webhook.token().to_owned();
        tokens.push(token.clone());
        let request = webhook.next().await?;
        let body = readWebhookBody(request).await?;
        if body != format!("body-{token}") {
            let message = format!("iteration {i}: expected body-{token}, got {body}");
            return Err(FatalError::msg(message).into());
        }
        webhook.dispose();
    }
    Ok(tokens)
}
