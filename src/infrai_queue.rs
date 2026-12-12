use reqwest::{header::RETRY_AFTER, Method, StatusCode};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use std::{env, time::Duration};
use thiserror::Error;

const BASE_URL: &str = "https://api.infrai.cc";
const MAX_RATE_LIMIT_RETRIES: u32 = 4;

#[derive(Debug, Error)]
pub enum InfraiError {
    #[error("INFRAI_API_KEY is not set")]
    MissingKey,
    #[error("INFRAI_QUEUE is not set")]
    MissingQueue,
    #[error("transport error: {0}")]
    Transport(#[from] reqwest::Error),
    #[error("Infrai rejected the request ({status}): {code}: {message}")]
    Rejected {
        status: u16,
        code: String,
        message: String,
    },
    #[error("Infrai service error ({status}): {message}")]
    Service { status: u16, message: String },
}

#[derive(Debug, Deserialize)]
struct Envelope<T> {
    ok: bool,
    data: Option<T>,
    error: Option<ApiError>,
    #[allow(dead_code)]
    metadata: Option<serde_json::Value>,
}

#[derive(Debug, Deserialize)]
struct ApiError {
    code: Option<String>,
    message: Option<String>,
    hint: Option<String>,
}

#[derive(Clone)]
pub struct InfraiQueue {
    http: reqwest::Client,
    api_key: String,
    queue: String,
}

#[derive(Debug, Serialize)]
struct PublishBody<'a, T> {
    queue: &'a str,
    payload: &'a T,
}

#[derive(Debug, Serialize)]
struct ConsumeBody<'a> {
    queue: &'a str,
    max_messages: u8,
    visibility_timeout: u32,
}

#[derive(Debug, Serialize)]
struct AckBody<'a> {
    queue: &'a str,
    message_id: &'a str,
}

#[derive(Debug, Deserialize)]
pub struct PublishedMessage {
    pub message_id: String,
}

#[derive(Debug, Deserialize)]
pub struct QueueMessage<T> {
    pub message_id: String,
    pub payload: T,
}

#[derive(Debug, Deserialize)]
struct Consumed<T> {
    messages: Vec<QueueMessage<T>>,
}

impl InfraiQueue {
    pub fn from_env() -> Result<Self, InfraiError> {
        let api_key = env::var("INFRAI_API_KEY").map_err(|_| InfraiError::MissingKey)?;
        let queue = env::var("INFRAI_QUEUE").map_err(|_| InfraiError::MissingQueue)?;
        Ok(Self {
            http: reqwest::Client::new(),
            api_key,
            queue,
        })
    }

    /// Canonical call marker: infrai.queue.publish
    pub async fn publish<T: Serialize>(
        &self,
        payload: &T,
        idempotency_key: &str,
    ) -> Result<PublishedMessage, InfraiError> {
        self.request(
            Method::POST,
            "/v1/queue/publish",
            &PublishBody {
                queue: &self.queue,
                payload,
            },
            Some(idempotency_key),
        )
        .await
    }

    pub async fn consume<T: DeserializeOwned>(
        &self,
        max_messages: u8,
        visibility_timeout: u32,
    ) -> Result<Vec<QueueMessage<T>>, InfraiError> {
        let data: Consumed<T> = self
            .request(
                Method::POST,
                "/v1/queue/consume",
                &ConsumeBody {
                    queue: &self.queue,
                    max_messages,
                    visibility_timeout,
                },
                None,
            )
            .await?;
        Ok(data.messages)
    }

    pub async fn ack(&self, message_id: &str) -> Result<serde_json::Value, InfraiError> {
        self.request(
            Method::POST,
            "/v1/queue/ack",
            &AckBody {
                queue: &self.queue,
                message_id,
            },
            Some(message_id),
        )
        .await
    }

    async fn request<B: Serialize, T: DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        body: &B,
        idempotency_key: Option<&str>,
    ) -> Result<T, InfraiError> {
        for attempt in 0..=MAX_RATE_LIMIT_RETRIES {
            let mut request = self
                .http
                .request(method.clone(), format!("{BASE_URL}{path}"))
                .bearer_auth(&self.api_key)
                .json(body);
            if let Some(key) = idempotency_key {
                request = request.header("Idempotency-Key", key);
            }

            let response = request.send().await?;
            let status = response.status();
            let retry_after = response
                .headers()
                .get(RETRY_AFTER)
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.parse::<u64>().ok());
            let envelope: Envelope<T> = response.json().await?;

            if status == StatusCode::TOO_MANY_REQUESTS && attempt < MAX_RATE_LIMIT_RETRIES {
                let seconds = retry_after.unwrap_or(1_u64 << attempt).min(30);
                tokio::time::sleep(Duration::from_secs(seconds)).await;
                continue;
            }

            if status.is_server_error() {
                let message = envelope
                    .error
                    .and_then(|error| error.message.or(error.hint))
                    .unwrap_or_else(|| "request could not be completed".to_owned());
                return Err(InfraiError::Service {
                    status: status.as_u16(),
                    message,
                });
            }

            if !envelope.ok {
                let error = envelope.error.unwrap_or(ApiError {
                    code: None,
                    message: None,
                    hint: None,
                });
                return Err(InfraiError::Rejected {
                    status: status.as_u16(),
                    code: error.code.unwrap_or_else(|| "REJECTED".to_owned()),
                    message: error
                        .message
                        .or(error.hint)
                        .unwrap_or_else(|| "request rejected".to_owned()),
                });
            }

            return envelope.data.ok_or_else(|| InfraiError::Service {
                status: status.as_u16(),
                message: "successful response omitted data".to_owned(),
            });
        }
        unreachable!("rate-limit loop returns on its final attempt")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, to_value};

    #[test]
    fn queue_request_bodies_match_required_contract_fields() {
        assert_eq!(
            to_value(PublishBody {
                queue: "payments",
                payload: &json!({"event": "captured"})
            })
            .unwrap(),
            json!({"queue": "payments", "payload": {"event": "captured"}})
        );
        assert_eq!(
            to_value(ConsumeBody {
                queue: "payments",
                max_messages: 1,
                visibility_timeout: 60
            })
            .unwrap(),
            json!({"queue": "payments", "max_messages": 1, "visibility_timeout": 60})
        );
        assert_eq!(
            to_value(AckBody {
                queue: "payments",
                message_id: "message-1"
            })
            .unwrap(),
            json!({"queue": "payments", "message_id": "message-1"})
        );
    }
}
