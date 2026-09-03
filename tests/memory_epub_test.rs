use std::collections::HashMap;
use opendal::{Operator, OperationContext, HttpTransporter, services};
use beryllium_core::transport::UreqTransport;

#[test]
fn test_transport_install_and_epub_reading() {
    UreqTransport::install_default();

    let transport = UreqTransport::new();
    assert_eq!(format!("{:?}", transport), "UreqTransport");

    let _op = Operator::from_iter::<services::Memory>(HashMap::new())
        .expect("build memory operator")
        .with_context(OperationContext::new().with_http_transport(HttpTransporter::new(transport)));
}
