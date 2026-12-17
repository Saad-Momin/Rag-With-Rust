use serde::{Deserialize, Serialize};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::Mutex;
use std::time::Instant;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DocType {
    Pdf,
    Html,
    Email,
    Text,
    Markdown,
}

impl DocType {
    pub fn from_path(p: &std::path::Path) -> Option<Self> {
        match p.extension()?.to_str()?.to_ascii_lowercase().as_str() {
            "pdf" => Some(Self::Pdf),
            "html" | "htm" => Some(Self::Html),
            "eml" => Some(Self::Email),
            "txt" => Some(Self::Text),
            "md" | "markdown" => Some(Self::Markdown),
            _ => None,
        }
    }
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Pdf => "pdf",
            Self::Html => "html",
            Self::Email => "email",
            Self::Text => "text",
            Self::Markdown => "markdown",
        }
    }
}

#[derive(Debug)]
pub struct RawDocument {
    /// Path relative to `input_dir`, with `/` separators.
    pub source_id: String,
    pub doc_type: DocType,
    pub content_hash: String,
    pub bytes: Vec<u8>,
}

#[derive(Clone, Debug)]
pub struct TextChunk {
    pub source_id: String,
    pub content_hash: String,
    pub doc_type: DocType,
    pub chunk_index: usize,
    /// Number of chunks of the owning document (used to know when a document is fully stored).
    pub total_chunks: usize,
    pub text: String,
}

#[derive(Clone, Debug)]
pub struct EmbeddedChunk {
    pub chunk: TextChunk,
    pub vector: Vec<f32>,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct DlqEntry {
    pub source_id: String,
    pub doc_type: String,
    pub stage: String,
    pub error: String,
    pub timestamp: u64,
}

#[derive(Debug, Serialize, Clone)]
pub struct StatusResponse {
    pub is_running: bool,
    pub docs_ingested: u64,
    pub docs_skipped: u64,
    pub docs_parsed: u64,
    pub docs_failed: u64,
    pub chunks_parsed: u64,
    pub chunks_embedded: u64,
    pub chunks_stored: u64,
    pub last_run_elapsed_ms: u64,
    pub logs: Vec<String>,
}

/// Live counters shared by all stages and the web server.
#[derive(Default)]
pub struct PipelineStats {
    pub is_running: AtomicBool,
    pub docs_ingested: AtomicU64,
    pub docs_skipped: AtomicU64,
    pub docs_parsed: AtomicU64,
    pub docs_failed: AtomicU64,
    pub chunks_parsed: AtomicU64,
    pub chunks_embedded: AtomicU64,
    pub chunks_stored: AtomicU64,
    final_elapsed_ms: AtomicU64,
    started: Mutex<Option<Instant>>,
    logs: Mutex<VecDeque<String>>,
}

const MAX_LOGS: usize = 200;

pub fn now_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

impl PipelineStats {
    /// Atomically marks a run as started and resets counters. Returns false if one is already running.
    pub fn try_begin(&self) -> bool {
        if self.is_running.compare_exchange(false, true, SeqCst, SeqCst).is_err() {
            return false;
        }
        for c in [
            &self.docs_ingested, &self.docs_skipped, &self.docs_parsed, &self.docs_failed,
            &self.chunks_parsed, &self.chunks_embedded, &self.chunks_stored,
        ] {
            c.store(0, SeqCst);
        }
        *self.started.lock().unwrap() = Some(Instant::now());
        true
    }

    pub fn end(&self) {
        if let Some(t) = *self.started.lock().unwrap() {
            self.final_elapsed_ms.store(t.elapsed().as_millis() as u64, SeqCst);
        }
        self.is_running.store(false, SeqCst);
    }

    pub fn inc(c: &AtomicU64, n: u64) {
        c.fetch_add(n, SeqCst);
    }

    pub fn log(&self, msg: impl Into<String>) {
        let msg = msg.into();
        tracing::info!("{msg}");
        let s = now_secs() % 86400;
        let line = format!("[{:02}:{:02}:{:02} UTC] {msg}", s / 3600, s % 3600 / 60, s % 60);
        let mut logs = self.logs.lock().unwrap();
        if logs.len() >= MAX_LOGS {
            logs.pop_front();
        }
        logs.push_back(line);
    }

    pub fn snapshot(&self) -> StatusResponse {
        let running = self.is_running.load(SeqCst);
        let elapsed = if running {
            self.started.lock().unwrap().map(|t| t.elapsed().as_millis() as u64).unwrap_or(0)
        } else {
            self.final_elapsed_ms.load(SeqCst)
        };
        StatusResponse {
            is_running: running,
            docs_ingested: self.docs_ingested.load(SeqCst),
            docs_skipped: self.docs_skipped.load(SeqCst),
            docs_parsed: self.docs_parsed.load(SeqCst),
            docs_failed: self.docs_failed.load(SeqCst),
            chunks_parsed: self.chunks_parsed.load(SeqCst),
            chunks_embedded: self.chunks_embedded.load(SeqCst),
            chunks_stored: self.chunks_stored.load(SeqCst),
            last_run_elapsed_ms: elapsed,
            logs: self.logs.lock().unwrap().iter().rev().take(50).cloned().collect(),
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct SearchRequest {
    pub query: String,
    #[serde(default = "default_top_k")]
    pub top_k: u64,
}
fn default_top_k() -> u64 {
    5
}

#[derive(Debug, Serialize)]
pub struct SearchHit {
    pub source_id: String,
    pub score: f32,
    pub text: String,
    pub chunk_index: u64,
    pub doc_type: String,
}

#[derive(Debug, Serialize)]
pub struct SearchResponse {
    pub results: Vec<SearchHit>,
}
