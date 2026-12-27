//! Streams steps write, and a stream a step returns.

use serde_json::{Value, json};
use workflow::devalue::Uint8Array;
use workflow::{ReadableStream, WritableStream, get_writable, sleep, step, stream, workflow};

use super::{Result, fixtures, secs};

fixtures! {
    workflows: [
        outputStreamInsideStepWorkflow,
        outputStreamWorkflow,
        readableStreamWorkflow,
        utf8StreamWorkflow,
    ],
    steps: [
        genReadableStream,
        stepCloseOutputStream,
        stepCloseOutputStreamInsideStep,
        stepWithNamedOutputStreamInsideStep,
        stepWithOutputStreamBinary,
        stepWithOutputStreamInsideStep,
        stepWithOutputStreamObject,
    ],
}

#[step]
async fn genReadableStream() -> Result<ReadableStream<Uint8Array>> {
    let (writer, readable) = stream::readable_stream().await?;
    for i in 0..10 {
        writer.write(format!("{i}\n")).await?;
        tokio::time::sleep(secs(1)).await;
    }
    writer.close().await?;
    Ok(readable)
}

#[workflow]
async fn readableStreamWorkflow() -> Result<ReadableStream<Uint8Array>> {
    genReadableStream().await
}

#[step]
async fn stepWithOutputStreamBinary(writable: WritableStream, text: String) -> Result<()> {
    writable.get_writer().await?.write(text).await
}

#[step]
async fn stepWithOutputStreamObject(writable: WritableStream, object: Value) -> Result<()> {
    writable.get_writer().await?.write_value(&object).await
}

#[step]
pub async fn stepCloseOutputStream(writable: WritableStream) -> Result<()> {
    writable.get_writer().await?.close().await
}

#[workflow]
async fn outputStreamWorkflow() -> Result<String> {
    let writable = get_writable("")?;
    let named = get_writable("test")?;
    sleep(secs(1)).await;
    stepWithOutputStreamBinary(writable.clone(), "Hello, world!".into()).await?;
    sleep(secs(1)).await;
    stepWithOutputStreamBinary(named.clone(), "Hello, named stream!".into()).await?;
    sleep(secs(1)).await;
    stepWithOutputStreamObject(writable.clone(), json!({ "foo": "test" })).await?;
    sleep(secs(1)).await;
    stepWithOutputStreamObject(named.clone(), json!({ "foo": "bar" })).await?;
    sleep(secs(1)).await;
    stepCloseOutputStream(writable).await?;
    stepCloseOutputStream(named).await?;
    Ok("done".into())
}

#[step]
async fn stepWithOutputStreamInsideStep(text: String) -> Result<()> {
    stream::writer("").await?.write(text).await
}

#[step]
async fn stepWithNamedOutputStreamInsideStep(namespace: String, object: Value) -> Result<()> {
    stream::writer(&namespace).await?.write_value(&object).await
}

#[step]
async fn stepCloseOutputStreamInsideStep(namespace: Option<String>) -> Result<()> {
    let namespace = namespace.unwrap_or_default();
    stream::writer(&namespace).await?.close().await
}

#[workflow]
async fn outputStreamInsideStepWorkflow() -> Result<String> {
    sleep(secs(1)).await;
    stepWithOutputStreamInsideStep("Hello from step!".into()).await?;
    sleep(secs(1)).await;
    let message = json!({ "message": "Hello from named stream in step!" });
    stepWithNamedOutputStreamInsideStep("step-ns".into(), message).await?;
    sleep(secs(1)).await;
    stepWithOutputStreamInsideStep("Second message".into()).await?;
    sleep(secs(1)).await;
    stepWithNamedOutputStreamInsideStep("step-ns".into(), json!({ "counter": 42 })).await?;
    sleep(secs(1)).await;
    stepCloseOutputStreamInsideStep(None).await?;
    stepCloseOutputStreamInsideStep(Some("step-ns".into())).await?;
    Ok("done".into())
}

#[workflow]
async fn utf8StreamWorkflow() -> Result<String> {
    let writable = get_writable("")?;
    sleep(secs(1)).await;
    for text in [
        "Hello, world!".to_owned(),
        "Café — naïve résumé".to_owned(),
        "你好，世界！🌍✨".to_owned(),
        "مرحبا بالعالم".to_owned(),
        json!({ "greeting": "안녕하세요", "emoji": "🎉" }).to_string(),
    ] {
        stepWithOutputStreamBinary(writable.clone(), text).await?;
    }
    stepCloseOutputStream(writable).await?;
    Ok("done".into())
}
