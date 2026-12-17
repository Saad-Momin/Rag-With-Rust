mod email;
mod html;
mod pdf;

use crate::models::{DocType, RawDocument};
use anyhow::{anyhow, Result};
use std::panic::{catch_unwind, AssertUnwindSafe};

/// Extracts clean text from a document, dispatching on its type.
/// Parser panics (common with malformed PDFs) are converted into errors.
pub fn extract_text(doc: &RawDocument) -> Result<String> {
    let bytes = &doc.bytes;
    let res = catch_unwind(AssertUnwindSafe(|| match doc.doc_type {
        DocType::Pdf => pdf::extract(bytes),
        DocType::Html => Ok(html::extract(&String::from_utf8_lossy(bytes))),
        DocType::Email => email::extract(bytes),
        DocType::Text | DocType::Markdown => Ok(String::from_utf8_lossy(bytes).into_owned()),
    }));
    let text = match res {
        Ok(r) => r?,
        Err(_) => return Err(anyhow!("parser panicked (malformed {} file)", doc.doc_type.as_str())),
    };
    let text = text.replace('\0', "");
    if text.trim().is_empty() {
        return Err(anyhow!("no extractable text"));
    }
    Ok(text)
}
