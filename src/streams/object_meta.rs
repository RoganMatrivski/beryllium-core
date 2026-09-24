use rustc_hash::FxHasher;
use std::hash::{Hash, Hasher};

#[boltffi::data]
#[derive(Clone)]
pub struct ObjectMeta {
    pub path: String,
    pub size: u64,
    pub last_modified: u64,
    pub etag: String,
    pub is_file: bool,
}

impl From<&opendal::Metadata> for ObjectMeta {
    fn from(value: &opendal::Metadata) -> Self {
        Self {
            path: "".into(),
            size: value.content_length(),
            last_modified: value
                .last_modified()
                .map(|x| x.into_inner().as_millisecond() as u64)
                .unwrap_or_default(),
            etag: value.etag().unwrap_or_default().to_string(),
            is_file: value.is_file(),
        }
    }
}

impl ObjectMeta {
    pub fn with_path(self, path: String) -> Self {
        Self { path, ..self }
    }
}

impl ObjectMeta {
    pub fn fingerprint(&self) -> u64 {
        let mut hasher = FxHasher::default();

        self.path.hash(&mut hasher);
        self.is_file.hash(&mut hasher);

        // Strip quoting / weak-validator prefixes ("abc" vs "\"abc\"" vs
        // "W/\"abc\"") so an equivalent etag hashes the same either way.
        let etag = self.etag.trim();
        let etag = etag.strip_prefix("W/").unwrap_or(etag).trim_matches('"');

        if etag.is_empty() {
            // No real etag (fs, memory, and others) — fall back to the
            // classic size+mtime signature.
            0u8.hash(&mut hasher);
            self.size.hash(&mut hasher);
            self.last_modified.hash(&mut hasher);
        } else {
            1u8.hash(&mut hasher);
            etag.hash(&mut hasher);
        }

        hasher.finish()
    }
}
