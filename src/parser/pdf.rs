use anyhow::{Context, Result};

pub fn extract(bytes: &[u8]) -> Result<String> {
    pdf_extract::extract_text_from_mem(bytes).context("PDF extraction failed")
}
