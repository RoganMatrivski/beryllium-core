use beryllium_core::{BerylliumCore, transport::ReqwestTransport};

pub async fn _main() -> eyre::Result<()> {
    // Install ReqwestTransport globally for any OpenDAL operator created
    ReqwestTransport::install_default();

    // Creds come from the environment (see .env), never from source.
    let env = |k: &str| std::env::var(k).map_err(|_| eyre::eyre!("missing env var {k}"));
    let core = BerylliumCore::new(
        "b2".into(),
        std::collections::HashMap::from([
            ("application_key_id".to_string(), env("B2_APPLICATION_ID")?),
            ("application_key".to_string(), env("B2_APPLICATION_KEY")?),
            ("bucket".to_string(), env("BUCKET_NAME")?),
            ("bucket_id".to_string(), env("BUCKET_ID")?),
            ("root".to_string(), "lightnovels/".into()),
        ]),
    )?;

    core.check().await?;

    let books = core.get_books("".into(), false).await?;
    println!("{} epubs at root", books.len());

    Ok(())
}

pub fn main() -> eyre::Result<()> {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    rt.block_on(_main())?;
    Ok(())
}
