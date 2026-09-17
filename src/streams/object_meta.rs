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
