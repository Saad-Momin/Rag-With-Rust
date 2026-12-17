use crate::models::{DocType, PipelineStats, RawDocument};
use crate::pipeline::{fail_doc, AppCtx};
use anyhow::Result;
use futures::StreamExt;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc::Sender;

/// Persisted `source_id -> content_hash` map of documents that were fully stored.
pub struct StateStore {
    path: PathBuf,
    inner: Mutex<(HashMap<String, String>, usize)>,
}

impl StateStore {
    pub fn load(path: PathBuf) -> Self {
        let map = std::fs::read(&path)
            .ok()
            .and_then(|b| serde_json::from_slice(&b).ok())
            .unwrap_or_default();
        Self { path, inner: Mutex::new((map, 0)) }
    }

    pub fn is_unchanged(&self, source: &str, hash: &str) -> bool {
        self.inner.lock().unwrap().0.get(source).is_some_and(|h| h == hash)
    }

    pub fn commit(&self, source: &str, hash: &str) {
        let save = {
            let mut g = self.inner.lock().unwrap();
            g.0.insert(source.to_string(), hash.to_string());
            g.1 += 1;
            g.1 % 25 == 0
        };
        if save {
            let _ = self.save();
        }
    }

    pub fn save(&self) -> Result<()> {
        let data = serde_json::to_vec_pretty(&self.inner.lock().unwrap().0)?;
        let tmp = self.path.with_extension("json.tmp");
        std::fs::write(&tmp, data)?;
        std::fs::rename(&tmp, &self.path)?;
        Ok(())
    }
}

fn collect_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(rd) = std::fs::read_dir(dir) else { return };
    for e in rd.flatten() {
        let p = e.path();
        if e.file_name().to_string_lossy().starts_with('.') {
            continue;
        }
        let Ok(ft) = e.file_type() else { continue };
        if ft.is_dir() {
            collect_files(&p, out);
        } else if ft.is_file() && DocType::from_path(&p).is_some() {
            out.push(p);
        }
    }
}

fn source_id_of(root: &Path, path: &Path) -> String {
    path.strip_prefix(root).unwrap_or(path).to_string_lossy().replace('\\', "/")
}

fn load_file(root: &Path, path: &Path) -> Result<RawDocument, (String, String)> {
    let source_id = source_id_of(root, path);
    let bytes = std::fs::read(path).map_err(|e| (source_id.clone(), format!("read error: {e}")))?;
    Ok(RawDocument {
        doc_type: DocType::from_path(path).unwrap(),
        content_hash: blake3::hash(&bytes).to_hex().to_string(),
        source_id,
        bytes,
    })
}

/// Stage 1: scan, hash, skip unchanged, send downstream.
pub async fn run(ctx: Arc<AppCtx>, tx: Sender<RawDocument>) -> Result<()> {
    let root = ctx.cfg.input_dir.clone();
    tokio::fs::create_dir_all(&root).await?;
    let r = root.clone();
    let files = tokio::task::spawn_blocking(move || {
        let mut v = Vec::new();
        collect_files(&r, &mut v);
        v.sort();
        v
    })
    .await?;
    ctx.stats.log(format!("scan: found {} supported files in {}", files.len(), root.display()));

    let mut stream = futures::stream::iter(files)
        .map(|p| {
            let root = root.clone();
            tokio::task::spawn_blocking(move || load_file(&root, &p))
        })
        .buffered(8);

    while let Some(res) = stream.next().await {
        match res? {
            Ok(doc) => {
                if !ctx.dry_run && ctx.state.is_unchanged(&doc.source_id, &doc.content_hash) {
                    PipelineStats::inc(&ctx.stats.docs_skipped, 1);
                    continue;
                }
                PipelineStats::inc(&ctx.stats.docs_ingested, 1);
                if tx.send(doc).await.is_err() {
                    break; // downstream gone
                }
            }
            Err((source, err)) => {
                let dt = DocType::from_path(Path::new(&source)).map(|d| d.as_str()).unwrap_or("unknown");
                fail_doc(&ctx, &source, dt, "ingest", &err).await;
            }
        }
    }
    Ok(())
}
