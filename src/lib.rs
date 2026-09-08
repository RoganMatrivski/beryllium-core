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
    pub fn new() -> Self {
        UreqTransport::install_default();

        let opcfg = HashMap::from([
            (
                "application_key_id".to_string(),
                "XXXXXXXXXXXXXXXXXXXXXXXXX".to_string(),
            ),
            (
                "application_key".to_string(),
                "XXXXXXXXXXXXXXXXXXXXXXXXXXXXXXX".to_string(),
            ),
            ("bucket".to_string(), "RGMT-Books".to_string()),
            (
                "bucket_id".to_string(),
                "XXXXXXXXXXXXXXXXXXXXXXXX".to_string(),
            ),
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

    pub fn test(&self) -> Vec<String> {
        futures_executor::block_on(async {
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
        })
    }
}
