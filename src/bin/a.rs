use beryllium_core::{BerylliumCore, transport::ReqwestTransport};

pub async fn _main() -> eyre::Result<()> {
    // Install ReqwestTransport globally for any OpenDAL operator created
    ReqwestTransport::install_default();

    let core = BerylliumCore::new_test();

    core.check().await?;

    for x in core.test_etag().await.unwrap() {
        dbg!(x);
    }

    Ok(())
}

pub fn main() -> eyre::Result<()> {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    rt.block_on(_main())?;
    Ok(())
}
