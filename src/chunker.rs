use crate::models::{RawDocument, TextChunk};
use crate::parser;
use anyhow::{Context, Result};
use text_splitter::{ChunkConfig, TextSplitter};

/// Parses a document and splits it into overlapping chunks with metadata attached.
/// CPU-bound: call from a blocking/rayon context.
pub fn chunk_document(doc: &RawDocument, size: usize, overlap: usize) -> Result<Vec<TextChunk>> {
    let text = parser::extract_text(doc)?;
    let cfg = ChunkConfig::new(size).with_overlap(overlap).context("invalid chunk overlap")?;
    let splitter = TextSplitter::new(cfg);
    let pieces: Vec<&str> = splitter.chunks(&text).filter(|c| !c.trim().is_empty()).collect();
    let total = pieces.len();
    Ok(pieces
        .into_iter()
        .enumerate()
        .map(|(i, t)| TextChunk {
            source_id: doc.source_id.clone(),
            content_hash: doc.content_hash.clone(),
            doc_type: doc.doc_type,
            chunk_index: i,
            total_chunks: total,
            text: t.to_string(),
        })
        .collect())
}
