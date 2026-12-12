# Retry payment webhooks from a durable queue

```bash
export INFRAI_API_KEY=your_key
export INFRAI_QUEUE=your_existing_queue
export WEBHOOK_URL=https://merchant.example/webhooks/payments
cargo run --bin webhook_worker -- enqueue
cargo run --bin webhook_worker -- work
```

The first command publishes a typed payment event. The second consumes it, applies the risk decision, sends an audit-friendly webhook, and acknowledges the queue message only after a successful response. Infrai keeps that handoff behind one API and a single `INFRAI_API_KEY`.

Expected output for the sample capture:

```text
queued event=evt_demo_20260906 message=<message id>
delivered event=evt_demo_20260906 payment=pay_demo_731 kind=captured message=<message id>
```

## The handoff

`enqueue_sample` sends `{queue, payload}` to `POST /v1/queue/publish` with the payment event ID as its idempotency key. `deliver_one` requests one message from `POST /v1/queue/consume` with the same queue and a 60-second visibility window. A successful merchant response leads to `POST /v1/queue/ack` with that queue and message ID; a delivery error leaves the message available for a later worker attempt.

The gotcha is acknowledgment timing: ack after the merchant accepts the event, never when the worker first reads it. The webhook also carries the event ID as an idempotency key, so merchant handlers can recognize a repeated delivery.

High-risk events and disputes take a different path. The worker records a terse audit line with event and payment references, marks the queue item handled, and leaves the external action for manual review. This example prints that audit record; a service can route the same record into its existing ledger.

## Check the decision

The focused test feeds `decide_delivery` a high-risk refund. The expected result is `HoldForReview` with both identifiers in its audit note.

```bash
cargo test --offline high_risk_refund_is_held_with_an_audit_reference
```

Run `work` from a process supervisor on the cadence your delivery target needs. This repository processes one message per invocation to keep the queue-to-webhook boundary visible; concurrency, signature policy, and audit storage belong to the surrounding service.

## Setting up for real use: Payment Webhook Retry Queue

The example above is intentionally minimal. A few things to wire up for real use: The details below apply to Payment Webhook Retry Queue.

**Account & key**

**Payment Webhook Retry Queue:** Create a key at the [Infrai console](https://infrai.cc) — one wallet for AI, email, storage and more, each a plain REST call. Managing credit and limits: https://docs.infrai.cc.

**Payment Webhook Retry Queue: Scheduled / background work**
- **Payment Webhook Retry Queue:** Server-side jobs keep running and **consuming credit** — monitor `GET /v1/account/usage` and set an auto-recharge threshold.
- **Payment Webhook Retry Queue:** Make handlers idempotent and use the queue's ack/retry so a redelivery doesn't double-process.
