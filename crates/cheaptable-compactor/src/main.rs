//! `cheaptable-compactor` — remote compaction worker (spec FR-3.5, §9.2).
//!
//! TODO(M5): SlateDB `CompactionWorker`, tombstone/TTL purge, deferred S3 GC,
//! `export_vault` DbReader copy jobs.

use clap::Parser;

#[derive(Debug, Parser)]
#[command(version, about = "CheapTable remote compaction worker")]
struct Args {
    #[arg(long, env = "CT_S3_BUCKET")]
    s3_bucket: String,
    #[arg(long, env = "CT_COMPACTOR_CONCURRENCY", default_value_t = 4)]
    concurrency: usize,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    let args = Args::parse();
    tracing::info!(?args, "starting cheaptable-compactor");
    tokio::signal::ctrl_c().await?;
    Ok(())
}
