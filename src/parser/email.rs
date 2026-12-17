use super::html;
use anyhow::{anyhow, Result};
use mail_parser::{AddressList, MessageParser};

fn fmt_addr(a: Option<AddressList>) -> String {
    let Some(a) = a else { return String::new() };
    a.mailboxes()
        .map(|x| match (x.name(), x.address()) {
            (Some(n), Some(e)) => format!("{n} <{e}>"),
            (None, Some(e)) => e.to_string(),
            (Some(n), None) => n.to_string(),
            _ => String::new(),
        })
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>()
        .join(", ")
}

/// Headers (subject/from/to/date) followed by the body text.
pub fn extract(bytes: &[u8]) -> Result<String> {
    let msg = MessageParser::default().parse(bytes).ok_or_else(|| anyhow!("invalid .eml message"))?;
    let mut out = String::new();
    if let Some(s) = msg.subject() {
        out.push_str(&format!("Subject: {s}\n"));
    }
    let from = fmt_addr(msg.from());
    if !from.is_empty() {
        out.push_str(&format!("From: {from}\n"));
    }
    let to = fmt_addr(msg.to());
    if !to.is_empty() {
        out.push_str(&format!("To: {to}\n"));
    }
    if let Some(d) = msg.date() {
        out.push_str(&format!("Date: {}\n", d.to_rfc3339()));
    }
    out.push('\n');
    if let Some(t) = msg.body_text(0) {
        out.push_str(&t);
    } else if let Some(h) = msg.body_html(0) {
        out.push_str(&html::extract(&h));
    }
    Ok(out)
}
