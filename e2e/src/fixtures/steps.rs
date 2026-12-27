//! Steps several modules' fixtures call.

use serde::{Deserialize, Serialize};
use workflow::step;

use super::{date_now, fixtures, ms};

fixtures! {
    workflows: [],
    steps: [add, delayMsStep, doubleValue, timedDelayStep],
}

#[step]
pub async fn add(a: i64, b: i64) -> i64 {
    a + b
}

#[step]
pub async fn doubleValue(value: i64) -> i64 {
    value * 2
}

#[step]
pub async fn delayMsStep(delay_ms: u64, label: String) -> String {
    tokio::time::sleep(ms(delay_ms)).await;
    label
}

/// When a [`timedDelayStep`] ran.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Timed {
    label: String,
    started_at: u64,
    pub ended_at: u64,
}

#[step]
pub async fn timedDelayStep(delay_ms: u64, label: String) -> Timed {
    let started_at = date_now();
    tokio::time::sleep(ms(delay_ms)).await;
    Timed {
        label,
        started_at,
        ended_at: date_now(),
    }
}
