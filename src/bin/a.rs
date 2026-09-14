use std::collections::HashMap;

use beryllium_core::transport::UreqTransport;
use opendal::{
    OperationContext, Operator,
    services::{self},
};

pub async fn _main() -> eyre::Result<()> {
    // Install UreqTransport globally for any OpenDAL operator created
    UreqTransport::install_default();

    let opcfg = HashMap::from([
        (
            "application_key_id".to_string(),
            "XXXXXXXXXXXXXXXXXXXXXXXXX".into(),
        ),
        (
            "application_key".to_string(),
            "XXXXXXXXXXXXXXXXXXXXXXXXXXXXXXX".into(),
        ),
        ("bucket".to_string(), "RGMT-Books".into()),
        ("bucket_id".to_string(), "XXXXXXXXXXXXXXXXXXXXXXXX".into()),
        ("root".to_string(), "lightnovels/".into()),
    ]);

    use opendal::HttpTransporter;

    let transport = UreqTransport::new();
    let op = Operator::from_iter::<services::B2>(opcfg)?
        .with_context(OperationContext::new().with_http_transport(HttpTransporter::new(transport)));

    for entry in op.list("").await? {
        // println!("{}", entry.path());
        if !entry.path().ends_with(".epub") {
            continue;
        }
        eprintln!("PATH: {}", entry.path());
        beryllium_core::epub::read_epub_metadata(op.clone(), entry.path())?;
    }

    // println!("Initialized OpenDAL B2 Operator with UreqTransport!");
    Ok(())
}

pub fn main() -> eyre::Result<()> {
    futures_executor::block_on(_main())?;
    Ok(())
}
