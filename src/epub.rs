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
    // TODO: Fill as you wish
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
        self.read_epub_metadata_with_options(path, true, true).await
    }

    pub async fn read_epub_metadata_with_options(
        &self,
        path: &str,
        include_cover: bool,
        include_toc: bool,
    ) -> eyre::Result<EpubMeta> {
        let op = self.op.clone();
        let meta = op.stat(path).await?;
        let size = meta.content_length();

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

        Ok(EpubMeta {
            title,
            author,
            identifier,
            language,
            cover_image,
            toc: None,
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
