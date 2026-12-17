mod chunker;
mod config;
mod embedder;
mod ingest;
mod models;
mod parser;
mod pipeline;
mod server;
mod store;

use clap::Parser;
use tracing_subscriber::EnvFilter;

#[derive(Parser, Debug)]
#[command(version, about = "RAG ingestion worker with embedded web dashboard")]
struct Cli {
    /// Start the web dashboard + REST API instead of a one-shot CLI run.
    #[arg(long)]
    serve: bool,
    /// HTTP port for --serve.
    #[arg(long, env = "PORT", default_value_t = 8080)]
    port: u16,
    /// Parse and chunk only: no embedding calls, no Qdrant writes, no state changes.
    #[arg(long)]
    dry_run: bool,
    #[command(flatten)]
    config: config::Config,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let _ = dotenvy::dotenv();
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")))
        .init();
    let cli = Cli::parse();
    let ctx = pipeline::AppCtx::new(cli.config, cli.dry_run)?;

    if cli.serve {
        server::serve(ctx, cli.port).await
    } else {
        let s = pipeline::run_blocking(&ctx).await?;
        println!(
            "done in {} ms: ingested={} skipped={} parsed={} failed={} chunks_parsed={} embedded={} stored={}",
            s.last_run_elapsed_ms, s.docs_ingested, s.docs_skipped, s.docs_parsed, s.docs_failed,
            s.chunks_parsed, s.chunks_embedded, s.chunks_stored
        );
        if s.docs_failed > 0 {
            eprintln!("{} document(s) failed; see {}", s.docs_failed, ctx.cfg.dlq_file.display());
            std::process::exit(2);
        }
        Ok(())
    }
}
