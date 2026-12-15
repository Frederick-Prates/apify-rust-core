use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use reqwest::StatusCode;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tokio::fs;
use tracing::{debug, info, warn};
use uuid::Uuid;

use crate::config::ApifyConfig;
use crate::error::{CoreError, Result};

/// Outcome of a Pay-Per-Event (PPE) charge call.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChargeOutcome {
    pub event_name: String,
    pub requested_count: u64,
    pub charged_count: u64,
    pub limit_reached: bool,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct ChargeRequest<'a> {
    event_name: &'a str,
    count: u64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ChargeApiResponse {
    data: Option<ChargeApiData>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ChargeApiData {
    charged_count: Option<u64>,
    event_charge_limit_reached: Option<bool>,
}

#[derive(Debug, Deserialize)]
struct NamedStoreEnvelope {
    data: NamedStoreData,
}

#[derive(Debug, Deserialize)]
struct NamedStoreData {
    id: String,
}

/// Lightweight Apify runtime client supporting:
/// - Default Key-Value Store (`INPUT`, `OUTPUT`, arbitrary JSON records)
/// - Named Key-Value Stores (for persistent cross-run state like delta snapshots)
/// - Default Dataset batch pushing
/// - Pay-Per-Event (PPE) charging with idempotency keys & 402 budget-cap handling
/// - Automatic local filesystem emulation under `storage/` when running offline
pub struct ApifyActor {
    config: ApifyConfig,
    http: reqwest::Client,
    local_dataset_counter: AtomicU64,
    ppe_disabled: AtomicBool,
}

impl ApifyActor {
    pub fn from_env() -> Result<Self> {
        let config = ApifyConfig::from_env();
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(30))
            .user_agent("apify-rust-core/0.1")
            .build()?;

        Ok(Self {
            config,
            http,
            local_dataset_counter: AtomicU64::new(1),
            ppe_disabled: AtomicBool::new(false),
        })
    }

    pub fn config(&self) -> &ApifyConfig {
        &self.config
    }

    fn auth_header(&self) -> Result<String> {
        let token = self
            .config
            .token
            .as_deref()
            .ok_or(CoreError::MissingEnv("APIFY_TOKEN"))?;
        Ok(format!("Bearer {token}"))
    }

    /// Reads and deserializes `INPUT` from the default Key-Value Store.
    pub async fn get_input<T: DeserializeOwned + Default>(&self) -> Result<T> {
        match self.get_kv_json::<T>(&self.config.default_kv_store_id, "INPUT").await? {
            Some(val) => Ok(val),
            None => {
                warn!("No INPUT record found; falling back to default input");
                Ok(T::default())
            }
        }
    }

    /// Writes a JSON record to the default Key-Value Store (e.g., `OUTPUT`).
    pub async fn set_output<T: Serialize>(&self, key: &str, value: &T) -> Result<()> {
        self.set_kv_json(&self.config.default_kv_store_id, key, value)
            .await
    }

    /// Resolves (or creates) a named Key-Value Store so state persists across Actor runs.
    /// Locally, maps directly to `storage/key_value_stores/<sanitized_name>`.
    pub async fn open_named_kv_store(&self, name: &str) -> Result<String> {
        let safe_name = sanitize_store_name(name);
        if !self.config.use_remote_api() {
            let dir = self.local_kv_dir(&safe_name);
            fs::create_dir_all(&dir).await?;
            return Ok(safe_name);
        }

        let url = format!(
            "{}/v2/key-value-stores?name={}",
            self.config.api_base_url, safe_name
        );
        let resp = self
            .http
            .post(&url)
            .header("Authorization", self.auth_header()?)
            .send()
            .await?;

        let status = resp.status();
        let body = resp.text().await?;
        if !status.is_success() {
            return Err(CoreError::Api {
                status: status.as_u16(),
                body,
            });
        }

        let parsed: NamedStoreEnvelope = serde_json::from_str(&body)?;
        Ok(parsed.data.id)
    }

    /// Reads an optional JSON record from a Key-Value Store (by store ID or local name).
    pub async fn get_kv_json<T: DeserializeOwned>(
        &self,
        store_id: &str,
        key: &str,
    ) -> Result<Option<T>> {
        if !self.config.use_remote_api() {
            let path = self.local_kv_path(store_id, key);
            if !path.exists() {
                return Ok(None);
            }
            let bytes = fs::read(&path).await?;
            let parsed = serde_json::from_slice(&bytes)?;
            return Ok(Some(parsed));
        }

        let url = format!(
            "{}/v2/key-value-stores/{store_id}/records/{key}",
            self.config.api_base_url
        );
        let resp = self
            .http
            .get(&url)
            .header("Authorization", self.auth_header()?)
            .send()
            .await?;

        if resp.status() == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        let status = resp.status();
        let body = resp.text().await?;
        if !status.is_success() {
            return Err(CoreError::Api {
                status: status.as_u16(),
                body,
            });
        }
        if body.trim().is_empty() {
            return Ok(None);
        }
        let parsed = serde_json::from_str(&body)?;
        Ok(Some(parsed))
    }

    /// Writes a JSON record to a Key-Value Store (by store ID or local name).
    pub async fn set_kv_json<T: Serialize>(
        &self,
        store_id: &str,
        key: &str,
        value: &T,
    ) -> Result<()> {
        let payload = serde_json::to_vec_pretty(value)?;
        if !self.config.use_remote_api() {
            let dir = self.local_kv_dir(store_id);
            fs::create_dir_all(&dir).await?;
            let path = self.local_kv_path(store_id, key);
            fs::write(&path, payload).await?;
            return Ok(());
        }

        let url = format!(
            "{}/v2/key-value-stores/{store_id}/records/{key}",
            self.config.api_base_url
        );
        let resp = self
            .http
            .put(&url)
            .header("Authorization", self.auth_header()?)
            .header("Content-Type", "application/json; charset=utf-8")
            .body(payload)
            .send()
            .await?;

        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await?;
            return Err(CoreError::Api {
                status: status.as_u16(),
                body,
            });
        }
        Ok(())
    }

    /// Pushes a batch of structured items to the default Dataset.
    pub async fn push_data<T: Serialize>(&self, items: &[T]) -> Result<()> {
        if items.is_empty() {
            return Ok(());
        }

        if !self.config.use_remote_api() {
            let dir = self
                .config
                .local_storage_dir
                .join("datasets")
                .join(&self.config.default_dataset_id);
            fs::create_dir_all(&dir).await?;
            for item in items {
                let idx = self.local_dataset_counter.fetch_add(1, Ordering::Relaxed);
                let file_path = dir.join(format!("{idx:09}.json"));
                let bytes = serde_json::to_vec_pretty(item)?;
                fs::write(file_path, bytes).await?;
            }
            return Ok(());
        }

        let url = format!(
            "{}/v2/datasets/{}/items",
            self.config.api_base_url, self.config.default_dataset_id
        );
        // Send in chunks of 100 items to stay well below payload size limits.
        for chunk in items.chunks(100) {
            let resp = self
                .http
                .post(&url)
                .header("Authorization", self.auth_header()?)
                .json(chunk)
                .send()
                .await?;
            let status = resp.status();
            if !status.is_success() {
                let body = resp.text().await?;
                return Err(CoreError::Api {
                    status: status.as_u16(),
                    body,
                });
            }
        }
        Ok(())
    }

    /// Charges a Pay-Per-Event (PPE) billing event via `POST /v2/actor-runs/{runId}/charge`.
    /// Uses a unique UUID `idempotency-key` and handles HTTP 402 gracefully as `BudgetExceeded`.
    /// When running locally (offline), logs the simulated charge and succeeds.
    pub async fn charge_event(&self, event_name: &str, count: u64) -> Result<ChargeOutcome> {
        if count == 0 {
            return Ok(ChargeOutcome {
                event_name: event_name.to_string(),
                requested_count: 0,
                charged_count: 0,
                limit_reached: false,
            });
        }

        if self.ppe_disabled.load(Ordering::Relaxed) {
            return Ok(ChargeOutcome {
                event_name: event_name.to_string(),
                requested_count: count,
                charged_count: 0,
                limit_reached: false,
            });
        }

        if !self.config.use_remote_api() {
            info!(
                event = event_name,
                count = count,
                "[LOCAL PPE] Simulated event charge"
            );
            return Ok(ChargeOutcome {
                event_name: event_name.to_string(),
                requested_count: count,
                charged_count: count,
                limit_reached: false,
            });
        }

        let run_id = self
            .config
            .run_id
            .as_deref()
            .ok_or(CoreError::MissingEnv("APIFY_ACTOR_RUN_ID"))?;

        let url = format!(
            "{}/v2/actor-runs/{run_id}/charge",
            self.config.api_base_url
        );
        let idempotency_key = Uuid::new_v4().to_string();
        let req_body = ChargeRequest { event_name, count };

        let mut attempt = 0u32;
        loop {
            attempt += 1;
            let resp = self
                .http
                .post(&url)
                .header("Authorization", self.auth_header()?)
                .header("idempotency-key", &idempotency_key)
                .json(&req_body)
                .send()
                .await?;

            let status = resp.status();
            if status == StatusCode::PAYMENT_REQUIRED {
                warn!(event = event_name, "User maxTotalChargeUsd limit reached (HTTP 402)");
                return Err(CoreError::BudgetExceeded {
                    event_name: event_name.to_string(),
                });
            }

            if status == StatusCode::TOO_MANY_REQUESTS && attempt < 3 {
                tokio::time::sleep(Duration::from_millis(250 * u64::from(attempt))).await;
                continue;
            }

            let body = resp.text().await?;
            if status.is_success() {
                let parsed: std::result::Result<ChargeApiResponse, _> =
                    serde_json::from_str(&body);
                let (charged_count, limit_reached) = match parsed {
                    Ok(ok) => {
                        let data = ok.data;
                        (
                            data.as_ref().and_then(|d| d.charged_count).unwrap_or(count),
                            data.as_ref()
                                .and_then(|d| d.event_charge_limit_reached)
                                .unwrap_or(false),
                        )
                    }
                    Err(_) => (count, false),
                };
                debug!(
                    event = event_name,
                    charged_count,
                    limit_reached,
                    "Charged PPE event"
                );
                return Ok(ChargeOutcome {
                    event_name: event_name.to_string(),
                    requested_count: count,
                    charged_count,
                    limit_reached,
                });
            }

            // If actor is running in free/unmonetized mode (HTTP 405) or event not yet configured (HTTP 400),
            // disable further PPE calls for this run and continue without crashing.
            if status == StatusCode::METHOD_NOT_ALLOWED
                || (status == StatusCode::BAD_REQUEST && body.contains("not configured"))
            {
                self.ppe_disabled.store(true, Ordering::Relaxed);
                warn!(
                    event = event_name,
                    status = status.as_u16(),
                    "PPE billing is not enabled on this Actor yet; continuing run in unmonetized mode"
                );
                return Ok(ChargeOutcome {
                    event_name: event_name.to_string(),
                    requested_count: count,
                    charged_count: 0,
                    limit_reached: false,
                });
            }

            return Err(CoreError::Api {
                status: status.as_u16(),
                body,
            });
        }
    }

    fn local_kv_dir(&self, store_id: &str) -> PathBuf {
        self.config
            .local_storage_dir
            .join("key_value_stores")
            .join(store_id)
    }

    fn local_kv_path(&self, store_id: &str, key: &str) -> PathBuf {
        let filename = if key.ends_with(".json") {
            key.to_string()
        } else {
            format!("{key}.json")
        };
        self.local_kv_dir(store_id).join(filename)
    }
}

fn sanitize_store_name(name: &str) -> String {
    let cleaned: String = name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' {
                c.to_ascii_lowercase()
            } else {
                '-'
            }
        })
        .collect();
    let trimmed = cleaned.trim_matches('-');
    if trimmed.is_empty() {
        "rag-delta-state".to_string()
    } else {
        trimmed.chars().take(63).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitize_store_name_normalizes_invalid_chars() {
        assert_eq!(
            sanitize_store_name("My_RAG State / 2026!"),
            "my-rag-state---2026"
        );
        assert_eq!(sanitize_store_name("!!!"), "rag-delta-state");
    }
}
