use opendal::options::ReadOptions;
use rc_zip_tokio::{HasCursor, ReadZipWithSize};
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncSeek, SeekFrom};

#[boltffi::data]
#[derive(Debug, Default)]
pub struct EpubMetaAsync {
    pub title: Option<String>,
    pub author: Option<String>,
    pub identifier: Option<String>,
    pub language: Option<String>,
    pub cover_image: Option<Vec<u8>>,
}

/// A single in-flight `read_options` call, boxed so it can be stored across
/// multiple `poll_read` invocations instead of being recreated (and dropped)
/// on every poll. Recreating a fresh future on every `Pending` is the classic
/// bug: it throws away the future that was responsible for waking the task
/// back up, so any backend that doesn't resolve synchronously on the first
/// poll (S3, HTTP, anything with real network latency) hangs forever.
type PendingRead = Pin<Box<dyn Future<Output = opendal::Result<opendal::Buffer>> + Send>>;

#[derive(Clone)]
pub struct OpendalCursor {
    op: opendal::Operator,
    path: String,
    offset: u64,
    size: u64,
}

/// Wraps `OpendalCursor` state plus whatever read is currently in flight.
/// `pending` is the piece that makes this genuinely async: it's the *same*
/// future polled repeatedly across calls until it resolves, rather than a
/// new one built (and discarded) on every call.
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
        // Safe: none of our fields are address-sensitive (no self-referential
        // data, no `PhantomPinned`), and the boxed future captures only owned
        // clones, not a borrow of `self`, so projecting a plain `&mut` out of
        // the `Pin` here doesn't violate any pinning guarantee.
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

            // `async move` erases read_options'(likely unnameable) concrete
            // future type down to just its `Output`, so we don't need to
            // name it to store it.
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
            // loop back around and poll the future we just stored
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
        // A seek invalidates whatever read was in flight at the old offset.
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

pub async fn read_epub_metadata_async(
    op: opendal::Operator,
    path: &str,
    include_cover: bool,
) -> eyre::Result<EpubMetaAsync> {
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

    let opf_path = super::epub::extract_opf_path(&container_xml)
        .ok_or_else(|| eyre::eyre!("failed to extract OPF path from container.xml"))?;

    let opf_entry = archive
        .by_name(&opf_path)
        .ok_or_else(|| eyre::eyre!("OPF file not found in zip: {}", opf_path))?;

    let opf_bytes = opf_entry.bytes().await?;
    let opf_xml = String::from_utf8(opf_bytes)?;

    let title = super::epub::extract_tag_content(&opf_xml, "dc:title");
    let author = super::epub::extract_tag_content(&opf_xml, "dc:creator");
    let identifier = super::epub::extract_tag_content(&opf_xml, "dc:identifier");
    let language = super::epub::extract_tag_content(&opf_xml, "dc:language");

    let mut cover_image = None;
    if include_cover {
        let mut cover_href = None;

        // 1. Try EPUB 3 cover property: <item id="..." href="..." properties="cover-image"/>
        for line in opf_xml.lines() {
            if line.contains("<item") && line.contains("cover-image") {
                if let Some(href) = super::epub::extract_attribute(line, "href") {
                    cover_href = Some(href);
                    break;
                }
            }
        }

        // 2. Try EPUB 2 meta: <meta name="cover" content="cover-item-id"/>
        if cover_href.is_none() {
            let mut cover_id = None;
            for line in opf_xml.lines() {
                if line.contains("<meta")
                    && (line.contains("name=\"cover\"") || line.contains("name='cover'"))
                {
                    if let Some(content) = super::epub::extract_attribute(line, "content") {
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
                        if let Some(href) = super::epub::extract_attribute(line, "href") {
                            cover_href = Some(href);
                            break;
                        }
                    }
                }
            }
        }

        // 3. Search for common cover filenames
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
            let full_cover_path = super::epub::resolve_path(&opf_path, &href);
            if let Some(entry) = archive
                .by_name(&full_cover_path)
                .or_else(|| archive.by_name(&href))
            {
                let bytes = entry.bytes().await?;
                cover_image = Some(bytes);
            }
        }
    }

    Ok(EpubMetaAsync {
        title,
        author,
        identifier,
        language,
        cover_image,
    })
}
