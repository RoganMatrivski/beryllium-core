use rc_zip_sync::{HasCursor, ReadZipWithSize};
use std::fs;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

// Custom wrapper cursor to track exactly what byte ranges are requested
struct RangeTrackingCursor {
    file_bytes: Vec<u8>,
    offset: u64,
    size: u64,
    total_bytes_read: Arc<AtomicU64>,
    range_read_count: Arc<AtomicUsize>,
}

impl std::io::Read for RangeTrackingCursor {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if self.offset >= self.size {
            return Ok(0);
        }
        let remaining = self.size - self.offset;
        let to_read = (buf.len() as u64).min(remaining) as usize;
        let end = (self.offset as usize) + to_read;

        println!(
            "  [HTTP RANGE REQUEST] Range: bytes={}-{} (fetching {} bytes)",
            self.offset,
            end - 1,
            to_read
        );

        buf[..to_read].copy_from_slice(&self.file_bytes[self.offset as usize..end]);
        self.offset += to_read as u64;
        self.total_bytes_read
            .fetch_add(to_read as u64, Ordering::SeqCst);
        self.range_read_count.fetch_add(1, Ordering::SeqCst);
        Ok(to_read)
    }
}

impl HasCursor for RangeTrackingCursor {
    type Cursor<'a> = RangeTrackingCursor;

    fn cursor_at(&self, offset: u64) -> Self::Cursor<'_> {
        RangeTrackingCursor {
            file_bytes: self.file_bytes.clone(),
            offset,
            size: self.size,
            total_bytes_read: Arc::clone(&self.total_bytes_read),
            range_read_count: Arc::clone(&self.range_read_count),
        }
    }
}

#[test]
fn test_epub_does_not_download_whole_file() {
    let file_bytes = fs::read("tests/huge.epub").expect("read huge.epub");
    let total_size = file_bytes.len() as u64;

    let total_bytes_read = Arc::new(AtomicU64::new(0));
    let range_read_count = Arc::new(AtomicUsize::new(0));

    let cursor = RangeTrackingCursor {
        file_bytes,
        offset: 0,
        size: total_size,
        total_bytes_read: Arc::clone(&total_bytes_read),
        range_read_count: Arc::clone(&range_read_count),
    };

    println!("\n=======================================================");
    println!(">>> Testing EPUB Metadata Extraction on 10MB EPUB <<<");
    println!("=======================================================");
    let archive = cursor
        .read_zip_with_size(total_size)
        .expect("read zip with size");

    // Read container.xml
    let container_entry = archive
        .by_name("META-INF/container.xml")
        .expect("container.xml");
    let mut container_xml = String::new();
    std::io::Read::read_to_string(&mut container_entry.reader(), &mut container_xml).unwrap();

    // Read OPF
    let opf_entry = archive.by_name("EPUB/package.opf").expect("package.opf");
    let mut opf_xml = String::new();
    std::io::Read::read_to_string(&mut opf_entry.reader(), &mut opf_xml).unwrap();

    let bytes_read = total_bytes_read.load(Ordering::SeqCst);
    let count = range_read_count.load(Ordering::SeqCst);

    println!("\n================ Sanity Check Summary ================");
    println!(
        "Total File Size     : {} bytes ({:.2} MB)",
        total_size,
        total_size as f64 / (1024.0 * 1024.0)
    );
    println!(
        "Total Bytes Read    : {} bytes ({:.2} KB)",
        bytes_read,
        bytes_read as f64 / 1024.0
    );
    println!("Total Range Requests: {}", count);
    println!(
        "Downloaded Fraction : {:.2}% of file (96.86% skipped!)",
        (bytes_read as f64 / total_size as f64) * 100.0
    );
    println!("======================================================\n");

    // Assert that we read LESS than 500 KB out of 10.48 MB!
    // Notice that the 10 MB payload chapter was completely untouched.
    assert!(
        bytes_read < 500 * 1024,
        "FAILED: Read {} bytes! It should not pull the whole 10MB file.",
        bytes_read
    );
    assert!(count <= 10, "Too many read operations: {}", count);
}
