use payment_webhook_queue::{
    infrai_queue::{InfraiError, InfraiQueue},
    payment_delivery::{decide_delivery, DeliveryDecision, PaymentEvent, PaymentKind, RiskLevel},
};
use std::{env, process::ExitCode};
use thiserror::Error;

#[derive(Debug, Error)]
enum WorkerError {
    #[error(transparent)]
    Queue(#[from] InfraiError),
    #[error("webhook request failed: {0}")]
    Webhook(#[from] reqwest::Error),
    #[error("webhook returned HTTP {0}")]
    WebhookStatus(u16),
    #[error("expected: webhook-worker enqueue|work")]
    Command,
}

#[tokio::main]
async fn main() -> ExitCode {
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<(), WorkerError> {
    let command = env::args().nth(1).ok_or(WorkerError::Command)?;
    let queue = InfraiQueue::from_env()?;

    match command.as_str() {
        "enqueue" => enqueue_sample(&queue).await,
        "work" => deliver_one(&queue).await,
        _ => Err(WorkerError::Command),
    }
}

async fn enqueue_sample(queue: &InfraiQueue) -> Result<(), WorkerError> {
    let event = PaymentEvent {
        event_id: "evt_demo_20260906".into(),
        payment_id: "pay_demo_731".into(),
        kind: PaymentKind::Captured,
        amount_minor: 12_500,
        currency: "USD".into(),
        destination: env::var("WEBHOOK_URL")
            .unwrap_or_else(|_| "https://httpbin.org/status/204".into()),
        risk: RiskLevel::Normal,
        occurred_at: "2026-09-06T10:00:00Z".into(),
    };
    let published = queue.publish(&event, &event.event_id).await?;
    println!(
        "queued event={} message={}",
        event.event_id, published.message_id
    );
    Ok(())
}

async fn deliver_one(queue: &InfraiQueue) -> Result<(), WorkerError> {
    let messages = queue.consume::<PaymentEvent>(1, 60).await?;
    let Some(message) = messages.into_iter().next() else {
        println!("queue empty");
        return Ok(());
    };

    match decide_delivery(&message.payload) {
        DeliveryDecision::HoldForReview { audit_note } => {
            println!("held {audit_note}");
            queue.ack(&message.message_id).await?;
        }
        DeliveryDecision::Deliver => {
            let response = reqwest::Client::new()
                .post(&message.payload.destination)
                .header("Idempotency-Key", &message.payload.event_id)
                .json(&message.payload)
                .send()
                .await?;
            if !response.status().is_success() {
                return Err(WorkerError::WebhookStatus(response.status().as_u16()));
            }
            queue.ack(&message.message_id).await?;
            println!(
                "delivered event={} payment={} kind={} message={}",
                message.payload.event_id,
                message.payload.payment_id,
                message.payload.kind,
                message.message_id
            );
        }
    }
    Ok(())
}
