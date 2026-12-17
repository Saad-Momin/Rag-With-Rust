# rag-worker

Single-binary RAG ingestion worker (PDF, HTML, .eml, .txt, .md → chunks → embeddings → Qdrant) with an embedded dashboard.

```
cp .env.example .env        # set EMBED_API_KEY etc.
docker run -p 6334:6334 qdrant/qdrant
cargo run --release                    # one-shot CLI ingest of INPUT_DIR
cargo run --release -- --dry-run       # parse + chunk only
cargo run --release -- --serve         # dashboard on http://localhost:8080
```

Pipeline: ingest (BLAKE3 + `ingest_state.json`) → parse/chunk (rayon) → embed (batched, semaphore, retry) → Qdrant.
Documents are marked done in the state file only after all their chunks are stored; failures go to `failed_docs.jsonl` (the DLQ, rewritten each run) and are retried on the next run.
Point ids are deterministic (`uuid v5` of `source_id#chunk_index`), so re-runs are idempotent.
Qdrant is reached over gRPC (default port 6334). For Ollama use `EMBED_URL=http://localhost:11434/v1` and set `VECTOR_DIM` to the model's dimension.
