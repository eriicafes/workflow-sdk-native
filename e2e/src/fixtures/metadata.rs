//! What workflows and steps read about their run and attempt.

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use workflow::devalue::Date;
use workflow::{Error, get_step_metadata, get_workflow_metadata, step, workflow};

use super::{Result, fixtures};

fixtures! {
    workflows: [metadataFromHelperWorkflow, workflowAndStepMetadataWorkflow],
    steps: [metadataHelperStep, stepWithMetadata],
}

/// `getWorkflowMetadata()`, as a fixture returns it.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WorkflowMetadata {
    workflow_name: String,
    workflow_run_id: String,
    workflow_started_at: Date,
    url: String,
    features: Features,
}

#[derive(Serialize, Deserialize)]
struct Features {
    encryption: bool,
}

/// `getStepMetadata()`, as a fixture returns it.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StepMetadata {
    step_name: String,
    step_id: String,
    step_started_at: Date,
    attempt: u32,
    max_attempts: u32,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StepView {
    step_metadata: StepMetadata,
    workflow_metadata: WorkflowMetadata,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WorkflowView {
    workflow_metadata: WorkflowMetadata,
    step_metadata: StepMetadata,
    inner_workflow_metadata: WorkflowMetadata,
}

fn workflow_metadata() -> Result<WorkflowMetadata> {
    let metadata = get_workflow_metadata().ok_or_else(|| Error::new("not in a run"))?;
    Ok(WorkflowMetadata {
        workflow_name: metadata.workflow_name,
        workflow_run_id: metadata.workflow_run_id,
        workflow_started_at: metadata.workflow_started_at.into(),
        url: metadata.url,
        features: Features {
            encryption: metadata.features.encryption,
        },
    })
}

fn step_metadata() -> Result<StepMetadata> {
    let metadata = get_step_metadata().ok_or_else(|| Error::new("not in a step"))?;
    Ok(StepMetadata {
        step_name: metadata.step_name,
        step_id: metadata.step_id,
        step_started_at: metadata.step_started_at.into(),
        attempt: metadata.attempt,
        max_attempts: metadata.max_attempts,
    })
}

#[step]
async fn stepWithMetadata() -> Result<StepView> {
    Ok(StepView {
        step_metadata: step_metadata()?,
        workflow_metadata: workflow_metadata()?,
    })
}

#[workflow]
async fn workflowAndStepMetadataWorkflow() -> Result<WorkflowView> {
    let outer = workflow_metadata()?;
    let step = stepWithMetadata().await?;
    Ok(WorkflowView {
        workflow_metadata: outer,
        step_metadata: step.step_metadata,
        inner_workflow_metadata: step.workflow_metadata,
    })
}

#[step]
async fn metadataHelperStep(label: String) -> Result<Value> {
    let run = workflow_metadata()?;
    let step = step_metadata()?;
    Ok(json!({
        "label": label,
        "workflowRunId": run.workflow_run_id,
        "stepId": step.step_id,
        "attempt": step.attempt,
    }))
}

#[workflow]
async fn metadataFromHelperWorkflow(label: String) -> Result<Value> {
    metadataHelperStep(label).await
}
