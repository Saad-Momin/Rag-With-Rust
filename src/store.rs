use crate::config::Config;
use crate::models::{EmbeddedChunk, SearchHit};
use anyhow::{Context, Result};
use qdrant_client::qdrant::{
    Condition, CreateCollectionBuilder, CreateFieldIndexCollectionBuilder, DeletePointsBuilder, Distance,
    FieldType, Filter, PointStruct, SearchPointsBuilder, UpsertPointsBuilder, VectorParamsBuilder,
};
use qdrant_client::{Payload, Qdrant};
use serde_json::json;
use uuid::Uuid;

const UPSERT_BATCH: usize = 256;

pub struct VectorStore {
    client: Qdrant,
    collection: String,
    dim: u64,
}

impl VectorStore {
    pub fn new(cfg: &Config) -> Result<Self> {
        let mut b = Qdrant::from_url(&cfg.qdrant_url).skip_compatibility_check();
        if let Some(k) = cfg.qdrant_api_key.as_ref().filter(|k| !k.is_empty()) {
            b = b.api_key(k.clone());
        }
        Ok(Self {
            client: b.build().context("failed to build Qdrant client")?,
            collection: cfg.collection.clone(),
            dim: cfg.vector_dim,
        })
    }

    /// Creates the collection (Cosine distance) if missing, plus a keyword index on `source_id`.
    pub async fn ensure_collection(&self) -> Result<()> {
        if self.client.collection_exists(&self.collection).await.context("cannot reach Qdrant")? {
            return Ok(());
        }
        self.client
            .create_collection(
                CreateCollectionBuilder::new(&self.collection)
                    .vectors_config(VectorParamsBuilder::new(self.dim, Distance::Cosine)),
            )
            .await
            .context("create_collection failed")?;
        // Speeds up delete-by-source_id; best effort.
        let _ = self
            .client
            .create_field_index(CreateFieldIndexCollectionBuilder::new(&self.collection, "source_id", FieldType::Keyword))
            .await;
        Ok(())
    }

    pub async fn delete_source(&self, source_id: &str) -> Result<()> {
        self.client
            .delete_points(
                DeletePointsBuilder::new(&self.collection)
                    .points(Filter::must([Condition::matches("source_id", source_id.to_string())]))
                    .wait(true),
            )
            .await
            .context("delete_points failed")?;
        Ok(())
    }

    /// Deterministic point id so re-ingesting the same chunk overwrites instead of duplicating.
    fn point_id(source_id: &str, idx: usize) -> String {
        Uuid::new_v5(&Uuid::NAMESPACE_URL, format!("{source_id}#{idx}").as_bytes()).to_string()
    }

    pub async fn upsert(&self, chunks: &[EmbeddedChunk]) -> Result<()> {
        for part in chunks.chunks(UPSERT_BATCH) {
            let points = part
                .iter()
                .map(|e| {
                    let c = &e.chunk;
                    let payload = Payload::try_from(json!({
                        "source_id": c.source_id,
                        "content_hash": c.content_hash,
                        "chunk_index": c.chunk_index,
                        "doc_type": c.doc_type.as_str(),
                        "text": c.text,
                    }))
                    .map_err(|e| anyhow::anyhow!("payload: {e}"))?;
                    Ok(PointStruct::new(Self::point_id(&c.source_id, c.chunk_index), e.vector.clone(), payload))
                })
                .collect::<Result<Vec<_>>>()?;
            self.client
                .upsert_points(UpsertPointsBuilder::new(&self.collection, points).wait(true))
                .await
                .context("upsert_points failed")?;
        }
        Ok(())
    }

    pub async fn search(&self, vector: Vec<f32>, top_k: u64) -> Result<Vec<SearchHit>> {
        let res = self
            .client
            .search_points(SearchPointsBuilder::new(&self.collection, vector, top_k).with_payload(true))
            .await
            .context("search failed")?;
        Ok(res
            .result
            .into_iter()
            .map(|p| {
                let s = |k: &str| p.payload.get(k).and_then(|v| v.as_str()).map(|s| s.to_string()).unwrap_or_default();
                SearchHit {
                    source_id: s("source_id"),
                    doc_type: s("doc_type"),
                    text: s("text"),
                    chunk_index: p.payload.get("chunk_index").and_then(|v| v.as_integer()).unwrap_or(0) as u64,
                    score: p.score,
                }
            })
            .collect())
    }
}
