use std::collections::HashMap;

use boltffi::*;
use opendal::{OperationContext, Operator, services};

use crate::transport::UreqTransport;

pub mod epub;
pub mod transport;

pub struct EpubEnumerator {
    op: opendal::Operator,
}

#[export]
impl EpubEnumerator {
    pub fn new_test() -> Self {
        Self::new(
            "XXXXXXXXXXXXXXXXXXXXXXXXX".into(),
            "XXXXXXXXXXXXXXXXXXXXXXXXXXXXXXX".into(),
            "RGMT-Books".into(),
            "XXXXXXXXXXXXXXXXXXXXXXXX".into(),
        )
    }

    pub fn new(
        app_key_id: String,
        app_key: String,
        bucket_name: String,
        bucket_id: String,
    ) -> Self {
        UreqTransport::install_default();

        let opcfg = HashMap::from([
            ("application_key_id".to_string(), app_key_id),
            ("application_key".to_string(), app_key),
            ("bucket".to_string(), bucket_name),
            ("bucket_id".to_string(), bucket_id),
            ("root".to_string(), "lightnovels/".to_string()),
        ]);

        use opendal::HttpTransporter;

        let transport = UreqTransport::new();
        let op = Operator::from_iter::<services::B2>(opcfg)
            .unwrap()
            .with_context(
                OperationContext::new().with_http_transport(HttpTransporter::new(transport)),
            );

        Self { op }
    }

    pub async fn test(&self) -> Vec<String> {
        match self.op.list("lightnovels/").await {
            Ok(entries) => {
                let names: Vec<String> =
                    entries.into_iter().map(|x| x.name().to_string()).collect();
                if names.is_empty() {
                    vec!["<empty list, no error>".to_string()]
                } else {
                    names
                }
            }
            Err(e) => vec![format!("ERROR: {e}")],
        }
    }
}
