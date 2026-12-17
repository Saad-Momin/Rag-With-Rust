use crate::config::Config;
use anyhow::{anyhow, bail, Context, Result};
use serde::Deserialize;
use serde_json::json;
use std::time::Duration;
use tokio::sync::Semaphore;

const MAX_ATTEMPTS: u32 = 6;

pub struct Embedder {
    client: reqwest::Client,
    url: String,
    api_key: Option<String>,
    model: String,
    dim: usize,
    sem: Semaphore,
}

#[derive(Deserialize)]
struct EmbResponse {
    data: Vec<EmbItem>,
}
#[derive(Deserialize)]
struct EmbItem {
    #[serde(default)]
    index: usize,
    embedding: Vec<f32>,
}

impl Embedder {
    pub fn new(cfg: &Config) -> Result<Self> {
        Ok(Self {
            client: reqwest::Client::builder()
                .timeout(Duration::from_secs(120))
                .connect_timeout(Duration::from_secs(15))
                .build()?,
            url: cfg.embeddings_endpoint(),
            api_key: cfg.embed_api_key.clone().filter(|k| !k.is_empty()),
            model: cfg.embed_model.clone(),
            dim: cfg.vector_dim as usize,
            sem: Semaphore::new(cfg.concurrency),
        })
    }

    pub async fn embed_query(&self, q: &str) -> Result<Vec<f32>> {
        self.embed_batch(&[q.to_string()]).await?.pop().ok_or_else(|| anyhow!("empty embedding response"))
    }

    /// Embeds one batch with a concurrency permit; retries 429/5xx/network errors with exponential backoff.
    pub async fn embed_batch(&self, texts: &[String]) -> Result<Vec<Vec<f32>>> {
        let _permit = self.sem.acquire().await?;
        let body = json!({ "model": self.model, "input": texts });
        let mut last_err = anyhow!("no attempts made");
        for attempt in 0..MAX_ATTEMPTS {
            if attempt > 0 {
                let delay = Duration::from_millis((500u64 << (attempt - 1)).min(30_000));
                tokio::time::sleep(delay).await;
            }
            let mut req = self.client.post(&self.url).json(&body);
            if let Some(k) = &self.api_key {
                req = req.bearer_auth(k);
            }
            let resp = match req.send().await {
                Ok(r) => r,
                Err(e) => {
                    last_err = anyhow!("request failed: {e}");
                    continue; // network error: retry
                }
            };
            let status = resp.status();
            if status.is_success() {
                let parsed: EmbResponse = resp.json().await.context("invalid embeddings response")?;
                return self.finish(parsed, texts.len());
            }
            let text = resp.text().await.unwrap_or_default();
            let err = anyhow!("embedding API returned {status}: {}", text.chars().take(300).collect::<String>());
            if status.as_u16() == 429 || status.is_server_error() {
                last_err = err;
                continue;
            }
            return Err(err); // 4xx other than 429: not retryable
        }
        Err(last_err.context(format!("giving up after {MAX_ATTEMPTS} attempts")))
    }

    fn finish(&self, mut r: EmbResponse, expected: usize) -> Result<Vec<Vec<f32>>> {
        if r.data.len() != expected {
            bail!("expected {expected} embeddings, got {}", r.data.len());
        }
        r.data.sort_by_key(|d| d.index);
        for d in &r.data {
            if d.embedding.len() != self.dim {
                bail!("embedding dimension {} does not match configured vector_dim {}", d.embedding.len(), self.dim);
            }
        }
        Ok(r.data.into_iter().map(|d| d.embedding).collect())
    }
}
