use beryllium_core::BerylliumCore;
use beryllium_core::error::Error;
use opendal::{Operator, services};
use std::collections::HashMap;

fn core() -> BerylliumCore {
    BerylliumCore::from_op(Operator::from_iter::<services::Memory>(HashMap::new()).expect("memory operator"))
}

#[tokio::test]
async fn write_then_read_and_list() {
    let core = core();
    core.write(".beryllium/sync.json".into(), b"{}".to_vec()).await.expect("write");
    core.write("book.epub".into(), b"x".to_vec()).await.expect("write");
    assert_eq!(core.get_book(".beryllium/sync.json".into()).await.expect("read"), b"{}");

    let all = core.list("".into(), true).await.expect("list");
    let mut paths: Vec<_> = all.iter().map(|m| m.path.clone()).collect();
    paths.sort();
    assert_eq!(paths, vec![".beryllium/sync.json", "book.epub"]);
    assert_eq!(core.get_books("".into(), true).await.expect("books").len(), 1);
}

#[tokio::test]
async fn missing_file_is_not_found() {
    match core().get_book("nope.json".into()).await {
        Err(Error::NotFound { .. }) => {}
        other => panic!("expected NotFound, got {other:?}"),
    }
}

#[tokio::test]
async fn read_range_returns_slice() {
    let core = core();
    core.write("f.bin".into(), b"0123456789".to_vec()).await.expect("write");
    assert_eq!(core.read_range("f.bin".into(), 2, 3).await.expect("range"), b"234");
    // OpenDAL rejects ranges past the end, so callers clamp `len` to the size.
    assert_eq!(core.read_range("f.bin".into(), 8, 2).await.expect("tail"), b"89");
}
