use scraper::{ElementRef, Html, Selector};

const SKIP: &[&str] = &["script", "style", "nav", "footer", "noscript", "head", "template"];
const BLOCK: &[&str] = &[
    "p", "div", "br", "li", "ul", "ol", "tr", "table", "section", "article", "blockquote", "pre",
    "h1", "h2", "h3", "h4", "h5", "h6", "header", "main", "aside", "form",
];

/// Text of an HTML document with script/style/nav/footer subtrees removed.
pub fn extract(html: &str) -> String {
    let doc = Html::parse_document(html);
    let mut out = String::new();
    if let Ok(sel) = Selector::parse("title") {
        if let Some(t) = doc.select(&sel).next() {
            out.push_str(t.text().collect::<String>().trim());
            out.push_str("\n\n");
        }
    }
    let body = Selector::parse("body").ok().and_then(|s| doc.select(&s).next());
    walk(body.unwrap_or_else(|| doc.root_element()), &mut out);
    normalize(&out)
}

fn walk(el: ElementRef, out: &mut String) {
    let name = el.value().name();
    if SKIP.contains(&name) {
        return;
    }
    let block = BLOCK.contains(&name);
    if block {
        out.push('\n');
    }
    for child in el.children() {
        if let Some(t) = child.value().as_text() {
            out.push_str(t);
        } else if let Some(e) = ElementRef::wrap(child) {
            walk(e, out);
        }
    }
    if block {
        out.push('\n');
    }
}

/// Collapse whitespace within lines and squeeze runs of blank lines.
pub fn normalize(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut blank = 0;
    for line in s.lines() {
        let l = line.split_whitespace().collect::<Vec<_>>().join(" ");
        if l.is_empty() {
            blank += 1;
            if blank == 1 && !out.is_empty() {
                out.push('\n');
            }
        } else {
            blank = 0;
            out.push_str(&l);
            out.push('\n');
        }
    }
    out.trim().to_string()
}
