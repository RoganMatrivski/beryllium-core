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
    pub cover_image: Option<Vec<u8>>,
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

    let title = extract_tag_content(&opf_xml, "dc:title");
    let author = extract_tag_content(&opf_xml, "dc:creator");
    let identifier = extract_tag_content(&opf_xml, "dc:identifier");
    let language = extract_tag_content(&opf_xml, "dc:language");

    let mut cover_image = None;

    // Try EPUB 3 cover property first: <item id="..." href="..." properties="cover-image"/>
    let mut cover_href = None;
    for line in opf_xml.lines() {
        if line.contains("<item") && line.contains("cover-image") {
            if let Some(href) = extract_attribute(line, "href") {
                cover_href = Some(href);
                break;
            }
        }
    }

    // If not found, try EPUB 2 meta: <meta name="cover" content="cover-item-id"/>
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
            // Find <item id="{id}" href="...">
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

    // If still not found, search for common names like cover.jpg, cover.png
    if cover_href.is_none() {
        for entry in archive.entries() {
            let name = &entry.name;
            let lower = name.to_lowercase();
            if (lower.contains("cover") || lower.contains("title"))
                && (lower.ends_with(".jpg") || lower.ends_with(".jpeg") || lower.ends_with(".png"))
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
            let mut reader = entry.reader();
            let mut buf = Vec::new();
            reader.read_to_end(&mut buf)?;
            cover_image = Some(buf);
        }
    }

    Ok(EpubMeta {
        title,
        author,
        identifier,
        language,
        cover_image,
    })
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
