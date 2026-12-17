use crate::config::Config;
use crate::embedder::Embedder;
use crate::ingest::{self, StateStore};
use crate::models::*;
use crate::store::VectorStore;
use crate::chunker;
use anyhow::Result;
use rayon::prelude::*;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use tokio::io::AsyncWriteExt;
use tokio::sync::mpsc::{self, Receiver, Sender};
use tokio::task::JoinSet;

/// Everything the pipeline and the web server share.
pub struct AppCtx {
    pub cfg: Config,
    pub dry_run: bool,
    pub stats: Arc<PipelineStats>,
    pub embedder: Embedder,
    pub store: VectorStore,
    pub state: StateStore,
    failed: Mutex<HashSet<String>>,
    dlq_lock: tokio::sync::Mutex<()>,
    pending: AtomicBool,
}

impl AppCtx {
    pub fn new(cfg: Config, dry_run: bool) -> Result<Arc<Self>> {
        cfg.validate()?;
        Ok(Arc::new(Self {
            embedder: Embedder::new(&cfg)?,
            store: VectorStore::new(&cfg)?,
            state: StateStore::load(cfg.state_file.clone()),
            stats: Arc::new(PipelineStats::default()),
            failed: Mutex::default(),
            dlq_lock: Default::default(),
            pending: AtomicBool::new(false),
            dry_run,
            cfg,
        }))
    }

    fn is_failed(&self, source: &str) -> bool {
        self.failed.lock().unwrap().contains(source)
    }
}

/// Records a failed document once per run: stats + dead-letter queue line.
pub async fn fail_doc(ctx: &AppCtx, source: &str, doc_type: &str, stage: &str, error: &str) {
    if !ctx.failed.lock().unwrap().insert(source.to_string()) {
        return;
    }
    PipelineStats::inc(&ctx.stats.docs_failed, 1);
    ctx.stats.log(format!("FAILED [{stage}] {source}: {error}"));
    let entry = DlqEntry {
        source_id: source.into(),
        doc_type: doc_type.into(),
        stage: stage.into(),
        error: error.into(),
        timestamp: now_secs(),
    };
    let _g = ctx.dlq_lock.lock().await;
    if let Ok(mut line) = serde_json::to_string(&entry) {
        line.push('\n');
        if let Ok(mut f) =
            tokio::fs::OpenOptions::new().create(true).append(true).open(&ctx.cfg.dlq_file).await
        {
            let _ = f.write_all(line.as_bytes()).await;
        }
    }
}

pub async fn read_dlq(path: &std::path::Path) -> Vec<DlqEntry> {
    let Ok(s) = tokio::fs::read_to_string(path).await else { return vec![] };
    s.lines().filter_map(|l| serde_json::from_str(l).ok()).collect()
}

/// Web mode: start a run in the background. Returns `false` if one is already running;
/// in that case a follow-up run is queued so freshly uploaded files are not missed.
pub fn spawn_run(ctx: Arc<AppCtx>) -> bool {
    if !ctx.stats.try_begin() {
        ctx.pending.store(true, SeqCst);
        return false;
    }
    tokio::spawn(async move {
        loop {
            execute(&ctx).await;
            ctx.stats.end();
            if ctx.pending.swap(false, SeqCst) && ctx.stats.try_begin() {
                continue;
            }
            break;
        }
    });
    true
}

/// CLI mode: run once and wait.
pub async fn run_blocking(ctx: &Arc<AppCtx>) -> Result<StatusResponse> {
    anyhow::ensure!(ctx.stats.try_begin(), "a run is already in progress");
    execute(ctx).await;
    ctx.stats.end();
    Ok(ctx.stats.snapshot())
}

async fn execute(ctx: &Arc<AppCtx>) {
    ctx.stats.log(if ctx.dry_run { "run started (dry-run)" } else { "run started" });
    if let Err(e) = run_once(ctx).await {
        ctx.stats.log(format!("run aborted: {e:#}"));
    } else {
        let s = ctx.stats.snapshot();
        ctx.stats.log(format!(
            "run finished: {} parsed, {} skipped, {} failed, {} chunks stored",
            s.docs_parsed, s.docs_skipped, s.docs_failed, s.chunks_stored
        ));
    }
}

async fn run_once(ctx: &Arc<AppCtx>) -> Result<()> {
    if !ctx.dry_run {
        ctx.store.ensure_collection().await?;
    }
    // The DLQ reflects the latest run: failed docs are never committed to state, so they are retried every run.
    ctx.failed.lock().unwrap().clear();
    if !ctx.dry_run {
        let _ = tokio::fs::remove_file(&ctx.cfg.dlq_file).await;
    }

    let (raw_tx, raw_rx) = mpsc::channel::<RawDocument>(64);
    let (chunk_tx, chunk_rx) = mpsc::channel::<Vec<TextChunk>>(64);

    let mut handles: Vec<tokio::task::JoinHandle<Result<()>>> = vec![];
    handles.push(tokio::spawn(ingest::run(ctx.clone(), raw_tx)));
    handles.push(tokio::spawn(parse_stage(ctx.clone(), raw_rx, chunk_tx)));
    if ctx.dry_run {
        handles.push(tokio::spawn(drain(chunk_rx)));
    } else {
        let (emb_tx, emb_rx) = mpsc::channel::<Vec<EmbeddedChunk>>(16);
        handles.push(tokio::spawn(embed_stage(ctx.clone(), chunk_rx, emb_tx)));
        handles.push(tokio::spawn(store_stage(ctx.clone(), emb_rx)));
    }

    // Join every stage (so channels drain and nothing is left dangling), then report the first error.
    let mut first_err = None;
    for h in handles {
        match h.await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => first_err = first_err.or(Some(e)),
            Err(e) => first_err = first_err.or(Some(anyhow::anyhow!("stage panicked: {e}"))),
        }
    }
    if !ctx.dry_run {
        let _ = ctx.state.save();
    }
    first_err.map_or(Ok(()), Err)
}

async fn drain(mut rx: Receiver<Vec<TextChunk>>) -> Result<()> {
    while rx.recv().await.is_some() {}
    Ok(())
}

/// Stage 2: batches of documents are parsed and chunked on the rayon pool, off the async runtime.
async fn parse_stage(ctx: Arc<AppCtx>, mut rx: Receiver<RawDocument>, tx: Sender<Vec<TextChunk>>) -> Result<()> {
    let (size, overlap, bs) = (ctx.cfg.chunk_size, ctx.cfg.chunk_overlap, ctx.cfg.parse_batch_size);
    let mut buf = Vec::with_capacity(bs);
    loop {
        buf.clear();
        if rx.recv_many(&mut buf, bs).await == 0 {
            return Ok(());
        }
        let docs = std::mem::take(&mut buf);
        let results = tokio::task::spawn_blocking(move || {
            docs.into_par_iter()
                .map(|d| {
                    let r = chunker::chunk_document(&d, size, overlap);
                    (d.source_id, d.doc_type, r)
                })
                .collect::<Vec<_>>()
        })
        .await?;
        for (source, dt, r) in results {
            match r {
                Ok(chunks) => {
                    PipelineStats::inc(&ctx.stats.docs_parsed, 1);
                    PipelineStats::inc(&ctx.stats.chunks_parsed, chunks.len() as u64);
                    if tx.send(chunks).await.is_err() {
                        return Ok(());
                    }
                }
                Err(e) => fail_doc(&ctx, &source, dt.as_str(), "parse", &format!("{e:#}")).await,
            }
        }
    }
}

/// Stage 3: batch chunks and embed concurrently (bounded by the embedder's semaphore).
async fn embed_stage(ctx: Arc<AppCtx>, mut rx: Receiver<Vec<TextChunk>>, tx: Sender<Vec<EmbeddedChunk>>) -> Result<()> {
    let bs = ctx.cfg.embed_batch_size;
    let max_inflight = ctx.cfg.concurrency * 2;
    let mut buf: Vec<TextChunk> = Vec::new();
    let mut set: JoinSet<()> = JoinSet::new();

    async fn launch(
        ctx: &Arc<AppCtx>,
        set: &mut JoinSet<()>,
        max_inflight: usize,
        batch: Vec<TextChunk>,
        tx: &Sender<Vec<EmbeddedChunk>>,
    ) {
        while set.len() >= max_inflight {
            set.join_next().await;
        }
        let (ctx, tx) = (ctx.clone(), tx.clone());
        set.spawn(async move {
            let texts: Vec<String> = batch.iter().map(|c| c.text.clone()).collect();
            match ctx.embedder.embed_batch(&texts).await {
                Ok(vecs) => {
                    PipelineStats::inc(&ctx.stats.chunks_embedded, vecs.len() as u64);
                    let out = batch.into_iter().zip(vecs).map(|(chunk, vector)| EmbeddedChunk { chunk, vector }).collect();
                    let _ = tx.send(out).await;
                }
                Err(e) => {
                    let msg = format!("{e:#}");
                    let mut seen = HashSet::new();
                    for c in &batch {
                        if seen.insert(c.source_id.clone()) {
                            fail_doc(&ctx, &c.source_id, c.doc_type.as_str(), "embed", &msg).await;
                        }
                    }
                }
            }
        });
    }

    while let Some(chunks) = rx.recv().await {
        buf.extend(chunks);
        while buf.len() >= bs {
            let batch: Vec<_> = buf.drain(..bs).collect();
            launch(&ctx, &mut set, max_inflight, batch, &tx).await;
        }
    }
    if !buf.is_empty() {
        launch(&ctx, &mut set, max_inflight, std::mem::take(&mut buf), &tx).await;
    }
    while set.join_next().await.is_some() {}
    Ok(())
}

/// Stage 4: delete stale chunks for each source, upsert, and commit fully-stored documents to the state file.
async fn store_stage(ctx: Arc<AppCtx>, mut rx: Receiver<Vec<EmbeddedChunk>>) -> Result<()> {
    // source_id -> (content_hash, chunks still to be stored)
    let mut progress: HashMap<String, (String, usize)> = HashMap::new();
    while let Some(batch) = rx.recv().await {
        let mut err: Option<String> = None;
        for e in &batch {
            let c = &e.chunk;
            if !progress.contains_key(&c.source_id) {
                progress.insert(c.source_id.clone(), (c.content_hash.clone(), c.total_chunks));
                if let Err(e) = ctx.store.delete_source(&c.source_id).await {
                    err = Some(format!("{e:#}"));
                    break;
                }
            }
        }
        if err.is_none() {
            if let Err(e) = ctx.store.upsert(&batch).await {
                err = Some(format!("{e:#}"));
            }
        }
        if let Some(msg) = err {
            let mut seen = HashSet::new();
            for e in &batch {
                if seen.insert(&e.chunk.source_id) {
                    fail_doc(&ctx, &e.chunk.source_id, e.chunk.doc_type.as_str(), "store", &msg).await;
                }
            }
            continue;
        }
        PipelineStats::inc(&ctx.stats.chunks_stored, batch.len() as u64);
        for e in &batch {
            if let Some((hash, remaining)) = progress.get_mut(&e.chunk.source_id) {
                *remaining = remaining.saturating_sub(1);
                if *remaining == 0 {
                    if !ctx.is_failed(&e.chunk.source_id) {
                        ctx.state.commit(&e.chunk.source_id, hash);
                    }
                    progress.remove(&e.chunk.source_id);
                }
            }
        }
    }
    Ok(())
}
