use symphony_rs::infra::cli;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    cli::run().await
}
