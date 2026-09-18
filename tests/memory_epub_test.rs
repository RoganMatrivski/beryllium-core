use beryllium_core::transport::ReqwestTransport;
use opendal::{HttpTransporter, OperationContext, Operator, services};
use std::collections::HashMap;

#[test]
fn test_transport_install_and_epub_reading() {
    ReqwestTransport::install_default();

    let transport = ReqwestTransport::new();
    assert_eq!(format!("{:?}", transport), "ReqwestTransport");

    let _op = Operator::from_iter::<services::Memory>(HashMap::new())
        .expect("build memory operator")
        .with_context(OperationContext::new().with_http_transport(HttpTransporter::new(transport)));
}

#[tokio::test]
async fn test_async_epub_reading_with_opendal() {
    let file_bytes = std::fs::read("tests/huge.epub").expect("read huge.epub");
    let op =
        Operator::from_iter::<services::Memory>(HashMap::new()).expect("build memory operator");
    op.write("huge.epub", file_bytes)
        .await
        .expect("write epub into opendal");

    let meta = beryllium_core::epub::EpubReader::new(op.clone())
        .read_epub_metadata("huge.epub")
        .await
        .expect("read epub metadata async");

    assert!(meta.title.is_some(), "title should exist");
    assert!(meta.author.is_some(), "author should exist");
    println!("Parsed EPUB Title: {:?}", meta.title);
}
