use serde::{Deserialize, Serialize};
use std::fmt;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PaymentEvent {
    pub event_id: String,
    pub payment_id: String,
    pub kind: PaymentKind,
    pub amount_minor: u64,
    pub currency: String,
    pub destination: String,
    pub risk: RiskLevel,
    pub occurred_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum PaymentKind {
    Captured,
    Refunded,
    DisputeOpened,
}

impl fmt::Display for PaymentKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let value = match self {
            Self::Captured => "captured",
            Self::Refunded => "refunded",
            Self::DisputeOpened => "dispute_opened",
        };
        f.write_str(value)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RiskLevel {
    Normal,
    High,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeliveryDecision {
    Deliver,
    HoldForReview { audit_note: String },
}

pub fn decide_delivery(event: &PaymentEvent) -> DeliveryDecision {
    if event.risk == RiskLevel::High || event.kind == PaymentKind::DisputeOpened {
        return DeliveryDecision::HoldForReview {
            audit_note: format!(
                "event={} payment={} action=manual_review risk={:?}",
                event.event_id, event.payment_id, event.risk
            ),
        };
    }
    DeliveryDecision::Deliver
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn high_risk_refund_is_held_with_an_audit_reference() {
        let event = PaymentEvent {
            event_id: "evt_1042".into(),
            payment_id: "pay_9001".into(),
            kind: PaymentKind::Refunded,
            amount_minor: 24_500,
            currency: "USD".into(),
            destination: "https://merchant.example/webhooks/payments".into(),
            risk: RiskLevel::High,
            occurred_at: "2026-09-06T09:30:00Z".into(),
        };

        assert_eq!(
            decide_delivery(&event),
            DeliveryDecision::HoldForReview {
                audit_note: "event=evt_1042 payment=pay_9001 action=manual_review risk=High".into()
            }
        );
    }
}
