use clap::Args;
use std::path::PathBuf;

/// Runtime configuration. Every field can be set via CLI flag or environment variable
/// (a `.env` file is loaded automatically).
#[derive(Args, Clone, Debug)]
pub struct Config {
    /// Directory that is recursively scanned for documents.
    #[arg(long, env = "INPUT_DIR", default_value = "./data")]
    pub input_dir: PathBuf,

    /// Qdrant gRPC endpoint.
    #[arg(long, env = "QDRANT_URL", default_value = "http://localhost:6334")]
    pub qdrant_url: String,

    #[arg(long, env = "QDRANT_API_KEY")]
    pub qdrant_api_key: Option<String>,

    #[arg(long, env = "QDRANT_COLLECTION", default_value = "documents")]
    pub collection: String,

    /// OpenAI-compatible base URL (e.g. https://api.openai.com/v1, http://localhost:11434/v1).
    /// `/embeddings` is appended unless already present.
    #[arg(long, env = "EMBED_URL", default_value = "https://api.openai.com/v1")]
    pub embed_url: String,

    #[arg(long, env = "EMBED_API_KEY", hide_env_values = true)]
    pub embed_api_key: Option<String>,

    #[arg(long, env = "EMBED_MODEL", default_value = "text-embedding-3-small")]
    pub embed_model: String,

    /// Embedding dimension; must match the model (and the Qdrant collection).
    #[arg(long, env = "VECTOR_DIM", default_value_t = 1536)]
    pub vector_dim: u64,

    /// Max characters per chunk.
    #[arg(long, env = "CHUNK_SIZE", default_value_t = 1000)]
    pub chunk_size: usize,

    #[arg(long, env = "CHUNK_OVERLAP", default_value_t = 100)]
    pub chunk_overlap: usize,

    /// Max concurrent embedding HTTP requests.
    #[arg(long, env = "CONCURRENCY", default_value_t = 4)]
    pub concurrency: usize,

    /// Chunks per embedding request.
    #[arg(long, env = "EMBED_BATCH_SIZE", default_value_t = 64)]
    pub embed_batch_size: usize,

    /// Documents per rayon parse batch.
    #[arg(long, env = "PARSE_BATCH_SIZE", default_value_t = 32)]
    pub parse_batch_size: usize,

    #[arg(long, env = "STATE_FILE", default_value = "ingest_state.json")]
    pub state_file: PathBuf,

    #[arg(long, env = "DLQ_FILE", default_value = "failed_docs.jsonl")]
    pub dlq_file: PathBuf,

    /// Directory with the dashboard (index.html).
    #[arg(long, env = "STATIC_DIR", default_value = "static")]
    pub static_dir: PathBuf,
}

impl Config {
    pub fn embeddings_endpoint(&self) -> String {
        let u = self.embed_url.trim_end_matches('/');
        if u.ends_with("/embeddings") { u.to_string() } else { format!("{u}/embeddings") }
    }

    pub fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(self.chunk_size > 0, "chunk_size must be > 0");
        anyhow::ensure!(self.chunk_overlap < self.chunk_size, "chunk_overlap must be < chunk_size");
        anyhow::ensure!(self.concurrency > 0, "concurrency must be > 0");
        anyhow::ensure!(self.embed_batch_size > 0 && self.parse_batch_size > 0, "batch sizes must be > 0");
        Ok(())
    }
}
