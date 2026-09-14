use opendal::options::ReadOptions;
use rc_zip_sync::{HasCursor, ReadZipWithSize};
use std::io::Read;

#[boltffi::data]
#[derive(Debug, Default)]
pub struct EpubMeta {
    pub title: Option<String>,
    pub author: Option<String>,
    pub identifier: Option<String>,
    pub language: Option<String>,
}

pub struct OpendalCursor {
    op: opendal::Operator,
    path: String,
    offset: u64,
    size: u64,
}

fn poll_ready<F: std::future::Future>(f: F) -> std::io::Result<F::Output> {
    let mut f = std::pin::pin!(f);
    let waker = std::task::Waker::noop();
    let mut cx = std::task::Context::from_waker(waker);
    match f.as_mut().poll(&mut cx) {
        std::task::Poll::Ready(val) => Ok(val),
        std::task::Poll::Pending => Err(std::io::Error::new(
            std::io::ErrorKind::WouldBlock,
            "transport operation was not immediately ready; make sure synchronous UreqTransport is configured",
        )),
    }
}

impl Read for OpendalCursor {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if self.offset >= self.size {
            return Ok(0);
        }
        let remaining = self.size - self.offset;
        let to_read = (buf.len() as u64).min(remaining);
        let end = self.offset + to_read;

        let opts = ReadOptions {
            range: (self.offset..end).into(),
            ..Default::default()
        };

        let bs = poll_ready(self.op.read_options(&self.path, opts))?
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e))?;

        let bytes = bs.to_bytes();
        let n = bytes.len();
        buf[..n].copy_from_slice(&bytes);
        self.offset += n as u64;
        Ok(n)
    }
}

impl HasCursor for OpendalCursor {
    type Cursor<'a> = OpendalCursor;

    fn cursor_at(&self, offset: u64) -> Self::Cursor<'_> {
        OpendalCursor {
            op: self.op.clone(),
            path: self.path.clone(),
            offset,
            size: self.size,
        }
    }
}

pub fn read_epub_metadata(op: opendal::Operator, path: &str) -> eyre::Result<EpubMeta> {
    let meta = poll_ready(op.stat(path))??;
    let size = meta.content_length();

    let cursor = OpendalCursor {
        op,
        path: path.to_string(),
        offset: 0,
        size,
    };

    let archive = cursor.read_zip_with_size(size)?;

    // 1. Read META-INF/container.xml
    let container_entry = archive
        .by_name("META-INF/container.xml")
        .ok_or_else(|| eyre::eyre!("META-INF/container.xml not found"))?;

    let mut container_xml = String::new();
    container_entry
        .reader()
        .read_to_string(&mut container_xml)?;

    let opf_path = extract_opf_path(&container_xml)
        .ok_or_else(|| eyre::eyre!("failed to extract OPF path from container.xml"))?;

    // 2. Read OPF package document
    let opf_entry = archive
        .by_name(&opf_path)
        .ok_or_else(|| eyre::eyre!("OPF file not found in zip: {}", opf_path))?;

    let mut opf_xml = String::new();
    opf_entry.reader().read_to_string(&mut opf_xml)?;

    let epub_meta = parse_opf_metadata(&opf_xml);
    Ok(epub_meta)
}

fn extract_opf_path(xml: &str) -> Option<String> {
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

fn extract_tag_content(xml: &str, tag_name: &str) -> Option<String> {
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

fn parse_opf_metadata(xml: &str) -> EpubMeta {
    EpubMeta {
        title: extract_tag_content(xml, "dc:title"),
        author: extract_tag_content(xml, "dc:creator"),
        identifier: extract_tag_content(xml, "dc:identifier"),
        language: extract_tag_content(xml, "dc:language"),
    }
}
