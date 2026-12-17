use anyhow::Result;
use clap::{Args, ValueEnum};
use surrealdb_cnf::ConfigMap;
use surrealdb_core::kvs::{Datastore, TransactionBuilderFactory};

#[derive(Clone, Debug, ValueEnum)]
enum LiveQueryRepairMode {
	/// Report durable live queries owned by absent or archived nodes without changing them.
	DryRun,
	/// Remove the durable live queries reported by `dry-run`.
	Apply,
}

#[derive(Args, Debug)]
pub struct FixCommandArguments {
	#[arg(help = "Database path used for storing data")]
	#[arg(env = "SURREAL_PATH", index = 1)]
	#[arg(default_value = "memory")]
	path: String,
	#[arg(
		long = "live-queries",
		value_enum,
		help = "Repair durable live queries owned by dead nodes"
	)]
	live_queries: Option<LiveQueryRepairMode>,
}

/// Repair durable state whose format is current but whose indexes or ownership
/// rows were left inconsistent by a historical failure.
pub async fn init<F: TransactionBuilderFactory>(
	composer: F,
	args: FixCommandArguments,
) -> Result<()> {
	composer.path_valid(&args.path)?;
	let Some(mode) = args.live_queries else {
		return Err(anyhow::anyhow!(
			"no repair selected; pass --live-queries dry-run, inspect the report, then pass --live-queries apply"
		));
	};
	// The same environment configuration `start` builds with: storage backends
	// parse their typed config (TiKV's mTLS paths among it) from this map, and a
	// repair against a cluster that needs it fails to connect without it.
	let datastore = Datastore::builder()
		.without_maintenance_tasks()
		.without_startup_transactions()
		.with_config(ConfigMap::from_env())
		.build_with_factory_path(&args.path, composer)
		.await?;
	let apply = matches!(mode, LiveQueryRepairMode::Apply);
	let report = datastore.repair_dead_live_queries(apply).await?;
	println!("{}", serde_json::to_string_pretty(&report)?);
	datastore.shutdown().await?;
	Ok(())
}
