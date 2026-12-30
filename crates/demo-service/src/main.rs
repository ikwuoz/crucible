use anyhow::Result;
use demo_service::{DemoConfig, build_router};

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt::init();
    let config = DemoConfig::from_env();
    let addr = std::env::var("DEMO_LISTEN").unwrap_or_else(|_| "127.0.0.1:9001".to_string());
    let app = build_router(config.clone())?;
    let listener = tokio::net::TcpListener::bind(&addr).await?;
    tracing::info!(
        %addr,
        variant = config.variant.as_str(),
        db = %config.db_path.display(),
        "demo-service listening"
    );
    axum::serve(listener, app).await?;
    Ok(())
}
