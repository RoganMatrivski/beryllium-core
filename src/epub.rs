use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use opendal::options::ReadOptions;
use rc_zip_tokio::{HasCursor, ReadZipWithSize};
use tokio::io::{AsyncRead, AsyncSeek, SeekFrom};

#[boltffi::data]
#[derive(Debug, Default, Clone)]
pub struct EpubMeta {
    pub title: Option<String>,
    pub author: Option<String>,
    pub identifier: Option<String>,
    pub language: Option<String>,
    pub cover_image: Option<Vec<u8>>,
    pub toc: Option<Vec<TocItem>>,
}

#[boltffi::data]
#[derive(Debug, Default, Clone)]
pub struct TocItem {
    pub title: String,
    pub href: String,
    pub children: Vec<TocItem>,
}

type PendingRead = Pin<Box<dyn Future<Output = opendal::Result<opendal::Buffer>> + Send>>;

#[derive(Clone)]
pub struct OpendalCursor {
    op: opendal::Operator,
    path: String,
    offset: u64,
    size: u64,
}

pub struct OpendalCursorReader {
    cursor: OpendalCursor,
    pending: Option<PendingRead>,
}

impl From<OpendalCursor> for OpendalCursorReader {
    fn from(cursor: OpendalCursor) -> Self {
        Self {
            cursor,
            pending: None,
        }
    }
}

impl AsyncRead for OpendalCursorReader {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let this = unsafe { self.get_unchecked_mut() };

        loop {
            if let Some(fut) = this.pending.as_mut() {
                return match fut.as_mut().poll(cx) {
                    Poll::Ready(Ok(bs)) => {
                        let bytes = bs.to_bytes();
                        let n = bytes.len();
                        buf.put_slice(&bytes);
                        this.cursor.offset += n as u64;
                        this.pending = None;
                        Poll::Ready(Ok(()))
                    }
                    Poll::Ready(Err(e)) => {
                        this.pending = None;
                        Poll::Ready(Err(std::io::Error::new(
                            std::io::ErrorKind::Other,
                            e.to_string(),
                        )))
                    }
                    Poll::Pending => Poll::Pending,
                };
            }

            if this.cursor.offset >= this.cursor.size {
                return Poll::Ready(Ok(()));
            }
            let remaining = this.cursor.size - this.cursor.offset;
            let to_read = (buf.remaining() as u64).min(remaining);
            if to_read == 0 {
                return Poll::Ready(Ok(()));
            }
            let start = this.cursor.offset;
            let end = start + to_read;

            let op = this.cursor.op.clone();
            let path = this.cursor.path.clone();

            this.pending = Some(Box::pin(async move {
                op.read_options(
                    &path,
                    ReadOptions {
                        range: (start..end).into(),
                        ..Default::default()
                    },
                )
                .await
            }));
        }
    }
}

impl AsyncSeek for OpendalCursorReader {
    fn start_seek(mut self: Pin<&mut Self>, position: SeekFrom) -> std::io::Result<()> {
        let new_offset = match position {
            SeekFrom::Start(n) => n as i64,
            SeekFrom::Current(n) => self.cursor.offset as i64 + n,
            SeekFrom::End(n) => self.cursor.size as i64 + n,
        };
        self.cursor.offset = new_offset.max(0) as u64;
        self.pending = None;
        Ok(())
    }

    fn poll_complete(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<u64>> {
        Poll::Ready(Ok(self.cursor.offset))
    }
}

impl HasCursor for OpendalCursor {
    type Cursor<'a>
        = OpendalCursorReader
    where
        Self: 'a;

    fn cursor_at(&self, offset: u64) -> Self::Cursor<'_> {
        OpendalCursorReader::from(OpendalCursor {
            op: self.op.clone(),
            path: self.path.clone(),
            offset,
            size: self.size,
        })
    }
}

pub struct EpubReader {
    pub op: opendal::Operator,
}

impl EpubReader {
    pub fn new(op: opendal::Operator) -> Self {
        Self { op }
    }

    pub async fn read_epub_metadata(&self, path: &str) -> eyre::Result<EpubMeta> {
        self.read_epub_metadata_with_options(path, true, true, None).await
    }

    /// `size`: the file size if the caller already knows it (e.g. from a listing),
    /// saving a `stat` round trip. `None` or 0 (some listings omit sizes) falls back to `stat`.
    pub async fn read_epub_metadata_with_options(
        &self,
        path: &str,
        include_cover: bool,
        include_toc: bool,
        size: Option<u64>,
    ) -> eyre::Result<EpubMeta> {
        let op = self.op.clone();
        let size = match size.filter(|s| *s > 0) {
            Some(s) => s,
            None => op.stat(path).await?.content_length(),
        };

        let cursor = OpendalCursor {
            op,
            path: path.to_string(),
            offset: 0,
            size,
        };

        let archive = cursor.read_zip_with_size(size).await?;

        let container_entry = archive
            .by_name("META-INF/container.xml")
            .ok_or_else(|| eyre::eyre!("META-INF/container.xml not found"))?;

        let container_bytes = container_entry.bytes().await?;
        let container_xml = String::from_utf8(container_bytes)?;

        let opf_path = extract_opf_path(&container_xml)
            .ok_or_else(|| eyre::eyre!("failed to extract OPF path from container.xml"))?;

        let opf_entry = archive
            .by_name(&opf_path)
            .ok_or_else(|| eyre::eyre!("OPF file not found in zip: {}", opf_path))?;

        let opf_bytes = opf_entry.bytes().await?;
        let opf_xml = String::from_utf8(opf_bytes)?;

        let title = extract_tag_content(&opf_xml, "dc:title");
        let author = extract_tag_content(&opf_xml, "dc:creator");
        let identifier = extract_tag_content(&opf_xml, "dc:identifier");
        let language = extract_tag_content(&opf_xml, "dc:language");

        let mut cover_image = None;
        if include_cover {
            let mut cover_href = None;

            for line in opf_xml.lines() {
                if line.contains("<item") && line.contains("cover-image") {
                    if let Some(href) = extract_attribute(line, "href") {
                        cover_href = Some(href);
                        break;
                    }
                }
            }

            if cover_href.is_none() {
                let mut cover_id = None;
                for line in opf_xml.lines() {
                    if line.contains("<meta")
                        && (line.contains("name=\"cover\"") || line.contains("name='cover'"))
                    {
                        if let Some(content) = extract_attribute(line, "content") {
                            cover_id = Some(content);
                            break;
                        }
                    }
                }
                if let Some(id) = cover_id {
                    for line in opf_xml.lines() {
                        if line.contains("<item")
                            && (line.contains(&format!("id=\"{}\"", id))
                                || line.contains(&format!("id='{}'", id)))
                        {
                            if let Some(href) = extract_attribute(line, "href") {
                                cover_href = Some(href);
                                break;
                            }
                        }
                    }
                }
            }

            if cover_href.is_none() {
                for entry in archive.entries() {
                    let name = &entry.name;
                    let lower = name.to_lowercase();
                    if (lower.contains("cover") || lower.contains("title"))
                        && (lower.ends_with(".jpg")
                            || lower.ends_with(".jpeg")
                            || lower.ends_with(".png"))
                    {
                        cover_href = Some(name.clone());
                        break;
                    }
                }
            }

            if let Some(href) = cover_href {
                let full_cover_path = resolve_path(&opf_path, &href);
                if let Some(entry) = archive
                    .by_name(&full_cover_path)
                    .or_else(|| archive.by_name(&href))
                {
                    let bytes = entry.bytes().await?;
                    cover_image = Some(bytes);
                }
            }
        }

        let mut toc = None;
        if include_toc {
            if let Some(toc_href) = extract_toc_href(&opf_xml) {
                let full_toc_path = resolve_path(&opf_path, &toc_href);
                if let Some(entry) = archive
                    .by_name(&full_toc_path)
                    .or_else(|| archive.by_name(&toc_href))
                {
                    if let Ok(bytes) = entry.bytes().await {
                        if let Ok(content) = String::from_utf8(bytes) {
                            let parsed = parse_toc(&content);
                            if !parsed.is_empty() {
                                toc = Some(parsed);
                            }
                        }
                    }
                }
            }
        }

        Ok(EpubMeta {
            title,
            author,
            identifier,
            language,
            cover_image,
            toc,
        })
    }
}

pub fn resolve_path(base: &str, relative: &str) -> String {
    if let Some(idx) = base.rfind('/') {
        format!("{}/{}", &base[..idx], relative)
    } else {
        relative.to_string()
    }
}

pub fn extract_attribute(line: &str, attr: &str) -> Option<String> {
    let pattern = format!("{path}=", path = attr);
    if let Some(idx) = line.find(&pattern) {
        let rest = &line[idx + pattern.len()..];
        let quote = rest.chars().next()?;
        if quote == '"' || quote == '\'' {
            let rest = &rest[1..];
            if let Some(end_idx) = rest.find(quote) {
                return Some(rest[..end_idx].to_string());
            }
        }
    }
    None
}

pub fn extract_opf_path(xml: &str) -> Option<String> {
    for line in xml.lines() {
        if line.contains("<rootfile") || line.contains("full-path=") {
            if let Some(idx) = xml.find("full-path=") {
                let rest = &xml[idx + "full-path=".len()..];
                let quote = rest.chars().next()?;
                if quote == '"' || quote == '\'' {
                    let rest = &rest[1..];
                    if let Some(end_idx) = rest.find(quote) {
                        return Some(rest[..end_idx].to_string());
                    }
                }
            }
        }
    }
    None
}

pub fn extract_tag_content(xml: &str, tag_name: &str) -> Option<String> {
    let open_pattern = format!("<{}", tag_name);
    let close_pattern = format!("</{}>", tag_name);

    if let Some(start_idx) = xml.find(&open_pattern) {
        let rest = &xml[start_idx..];
        if let Some(gt_idx) = rest.find('>') {
            let content_start = &rest[gt_idx + 1..];
            if let Some(end_idx) = content_start.find(&close_pattern) {
                let content = &content_start[..end_idx];
                return Some(content.trim().to_string());
            }
        }
    }
    None
}

pub fn extract_toc_href(opf_xml: &str) -> Option<String> {
    for line in opf_xml.lines() {
        if line.contains("<item") {
            if let Some(props) = extract_attribute(line, "properties") {
                if props.split_whitespace().any(|p| p == "nav") {
                    if let Some(href) = extract_attribute(line, "href") {
                        return Some(href);
                    }
                }
            }
        }
    }

    for line in opf_xml.lines() {
        if line.contains("<item") {
            if let Some(media_type) = extract_attribute(line, "media-type") {
                if media_type == "application/x-dtbncx+xml" {
                    if let Some(href) = extract_attribute(line, "href") {
                        return Some(href);
                    }
                }
            }
        }
    }

    let mut spine_toc_id = None;
    for line in opf_xml.lines() {
        if line.contains("<spine") {
            if let Some(toc_id) = extract_attribute(line, "toc") {
                spine_toc_id = Some(toc_id);
                break;
            }
        }
    }

    if let Some(toc_id) = spine_toc_id {
        for line in opf_xml.lines() {
            if line.contains("<item") {
                if let Some(id) = extract_attribute(line, "id") {
                    if id == toc_id {
                        if let Some(href) = extract_attribute(line, "href") {
                            return Some(href);
                        }
                    }
                }
            }
        }
    }

    for line in opf_xml.lines() {
        if line.contains("<item") {
            if let Some(id) = extract_attribute(line, "id") {
                if id.to_lowercase() == "ncx" {
                    if let Some(href) = extract_attribute(line, "href") {
                        return Some(href);
                    }
                }
            }
            if let Some(href) = extract_attribute(line, "href") {
                if href.to_lowercase().ends_with(".ncx") {
                    return Some(href);
                }
            }
        }
    }

    None
}

pub fn parse_toc(content: &str) -> Vec<TocItem> {
    if content.contains("<navPoint")
        || content.contains("<ncx")
        || content.contains("http://www.daisy.org/z3986/2005/ncx/")
    {
        parse_ncx_toc(content)
    } else {
        let items = parse_html_toc(content);
        if items.is_empty() {
            parse_ncx_toc(content)
        } else {
            items
        }
    }
}

pub fn parse_ncx_toc(xml: &str) -> Vec<TocItem> {
    let mut roots: Vec<TocItem> = Vec::new();
    let mut stack: Vec<TocItem> = Vec::new();

    let mut pos = 0;
    while pos < xml.len() {
        if let Some(open) = xml[pos..].find('<') {
            let tag_start = pos + open;
            if let Some(close) = xml[tag_start..].find('>') {
                let tag_end = tag_start + close;
                let tag_str = xml[tag_start + 1..tag_end].trim();
                let tag_name = tag_str
                    .split_whitespace()
                    .next()
                    .unwrap_or("")
                    .trim_start_matches('/');

                if tag_name.eq_ignore_ascii_case("navPoint") {
                    if tag_str.starts_with('/') {
                        if let Some(item) = stack.pop() {
                            if let Some(parent) = stack.last_mut() {
                                parent.children.push(item);
                            } else {
                                roots.push(item);
                            }
                        }
                    } else if !tag_str.ends_with('/') {
                        stack.push(TocItem::default());
                    }
                } else if tag_name.eq_ignore_ascii_case("text") && !stack.is_empty() {
                    if !tag_str.starts_with('/') && !tag_str.ends_with('/') {
                        let text_start = tag_end + 1;
                        if let Some(text_close) = xml[text_start..].find("</") {
                            let text = &xml[text_start..text_start + text_close];
                            let cleaned = text.trim();
                            if !cleaned.is_empty() {
                                if let Some(current) = stack.last_mut() {
                                    if current.title.is_empty() {
                                        current.title = cleaned.to_string();
                                    }
                                }
                            }
                        }
                    }
                } else if tag_name.eq_ignore_ascii_case("content") && !stack.is_empty() {
                    if let Some(src) = extract_attribute(tag_str, "src") {
                        if let Some(current) = stack.last_mut() {
                            current.href = src;
                        }
                    }
                }

                pos = tag_end + 1;
            } else {
                break;
            }
        } else {
            break;
        }
    }

    while let Some(item) = stack.pop() {
        if let Some(parent) = stack.last_mut() {
            parent.children.push(item);
        } else {
            roots.push(item);
        }
    }

    roots
}

pub fn parse_html_toc(html: &str) -> Vec<TocItem> {
    let mut roots: Vec<TocItem> = Vec::new();
    let mut stack: Vec<TocItem> = Vec::new();

    let search_area = if let Some(nav_start) = html.find("<nav") {
        if let Some(nav_end) = html[nav_start..].find("</nav>") {
            &html[nav_start..nav_start + nav_end + 6]
        } else {
            &html[nav_start..]
        }
    } else {
        html
    };

    let mut pos = 0;
    while pos < search_area.len() {
        if let Some(open) = search_area[pos..].find('<') {
            let tag_start = pos + open;
            if let Some(close) = search_area[tag_start..].find('>') {
                let tag_end = tag_start + close;
                let tag_str = search_area[tag_start + 1..tag_end].trim();
                let tag_name = tag_str
                    .split_whitespace()
                    .next()
                    .unwrap_or("")
                    .trim_start_matches('/');

                if tag_name.eq_ignore_ascii_case("li") {
                    if tag_str.starts_with('/') {
                        if let Some(item) = stack.pop() {
                            if !item.title.is_empty()
                                || !item.href.is_empty()
                                || !item.children.is_empty()
                            {
                                if let Some(parent) = stack.last_mut() {
                                    parent.children.push(item);
                                } else {
                                    roots.push(item);
                                }
                            }
                        }
                    } else if !tag_str.ends_with('/') {
                        stack.push(TocItem::default());
                    }
                } else if tag_name.eq_ignore_ascii_case("a") && !stack.is_empty() {
                    if !tag_str.starts_with('/') {
                        if let Some(href) = extract_attribute(tag_str, "href") {
                            if let Some(current) = stack.last_mut() {
                                if current.href.is_empty() {
                                    current.href = href;
                                }
                            }
                        }
                        let text_start = tag_end + 1;
                        if let Some(a_close) = search_area[text_start..].find("</a>") {
                            let raw_text = &search_area[text_start..text_start + a_close];
                            let cleaned = strip_html_tags(raw_text);
                            if !cleaned.is_empty() {
                                if let Some(current) = stack.last_mut() {
                                    if current.title.is_empty() {
                                        current.title = cleaned;
                                    }
                                }
                            }
                        }
                    }
                } else if tag_name.eq_ignore_ascii_case("span") && !stack.is_empty() {
                    if !tag_str.starts_with('/') {
                        let text_start = tag_end + 1;
                        if let Some(span_close) = search_area[text_start..].find("</span>") {
                            let raw_text = &search_area[text_start..text_start + span_close];
                            let cleaned = strip_html_tags(raw_text);
                            if !cleaned.is_empty() {
                                if let Some(current) = stack.last_mut() {
                                    if current.title.is_empty() {
                                        current.title = cleaned;
                                    }
                                }
                            }
                        }
                    }
                }

                pos = tag_end + 1;
            } else {
                break;
            }
        } else {
            break;
        }
    }

    while let Some(item) = stack.pop() {
        if !item.title.is_empty() || !item.href.is_empty() || !item.children.is_empty() {
            if let Some(parent) = stack.last_mut() {
                parent.children.push(item);
            } else {
                roots.push(item);
            }
        }
    }

    roots
}

pub fn strip_html_tags(s: &str) -> String {
    let mut result = String::new();
    let mut in_tag = false;
    for c in s.chars() {
        if c == '<' {
            in_tag = true;
        } else if c == '>' {
            in_tag = false;
        } else if !in_tag {
            result.push(c);
        }
    }
    result.trim().to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_extract_toc_href_epub3() {
        let opf = r#"
            <package>
                <manifest>
                    <item id="toc" href="nav.xhtml" media-type="application/xhtml+xml" properties="nav"/>
                </manifest>
            </package>
        "#;
        assert_eq!(extract_toc_href(opf), Some("nav.xhtml".to_string()));
    }

    #[test]
    fn test_extract_toc_href_epub2() {
        let opf = r#"
            <package>
                <spine toc="ncx_id"/>
                <manifest>
                    <item id="ncx_id" href="toc.ncx" media-type="application/x-dtbncx+xml"/>
                </manifest>
            </package>
        "#;
        assert_eq!(extract_toc_href(opf), Some("toc.ncx".to_string()));
    }

    #[test]
    fn test_parse_ncx_toc() {
        let ncx = r#"
            <ncx xmlns="http://www.daisy.org/z3986/2005/ncx/">
                <navMap>
                    <navPoint id="np-1">
                        <navLabel><text>Chapter 1</text></navLabel>
                        <content src="chapter1.xhtml"/>
                        <navPoint id="np-1-1">
                            <navLabel><text>Section 1.1</text></navLabel>
                            <content src="chapter1.xhtml#sec1"/>
                        </navPoint>
                    </navPoint>
                    <navPoint id="np-2">
                        <navLabel><text>Chapter 2</text></navLabel>
                        <content src="chapter2.xhtml"/>
                    </navPoint>
                </navMap>
            </ncx>
        "#;

        let toc = parse_toc(ncx);
        assert_eq!(toc.len(), 2);
        assert_eq!(toc[0].title, "Chapter 1");
        assert_eq!(toc[0].href, "chapter1.xhtml");
        assert_eq!(toc[0].children.len(), 1);
        assert_eq!(toc[0].children[0].title, "Section 1.1");
        assert_eq!(toc[0].children[0].href, "chapter1.xhtml#sec1");
        assert_eq!(toc[1].title, "Chapter 2");
        assert_eq!(toc[1].href, "chapter2.xhtml");
    }

    #[test]
    fn test_parse_html_toc() {
        let html = r#"
            <html xmlns="http://www.w3.org/1999/xhtml" xmlns:epub="http://www.idpf.org/2007/ops">
                <body>
                    <nav epub:type="toc">
                        <ol>
                            <li><a href="chap1.xhtml">Chapter 1</a>
                                <ol>
                                    <li><a href="chap1_1.xhtml">Section 1.1</a></li>
                                </ol>
                            </li>
                            <li><a href="chap2.xhtml">Chapter 2</a></li>
                        </ol>
                    </nav>
                </body>
            </html>
        "#;

        let toc = parse_toc(html);
        assert_eq!(toc.len(), 2);
        assert_eq!(toc[0].title, "Chapter 1");
        assert_eq!(toc[0].href, "chap1.xhtml");
        assert_eq!(toc[0].children.len(), 1);
        assert_eq!(toc[0].children[0].title, "Section 1.1");
        assert_eq!(toc[0].children[0].href, "chap1_1.xhtml");
        assert_eq!(toc[1].title, "Chapter 2");
        assert_eq!(toc[1].href, "chap2.xhtml");
    }
}
