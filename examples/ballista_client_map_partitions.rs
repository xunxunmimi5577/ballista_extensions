//! Cluster (Ballista) example for the `map_partitions` operator.
//!
//! This example demonstrates how to use the `map_partitions` operator
//! in a distributed Ballista cluster environment. The custom logical and
//! physical extension codecs handle serialization of the MapPartitions
//! plan nodes across the scheduler/executor boundary.
//!
//! UDF binaries are embedded at compile time via include_bytes! from udfs/.
//!
//! Prerequisites — Build UDFs first:
//! ```sh
//! bash build_udfs.sh
//! ```
//!
//! Then run:
//! ```sh
//! # Terminal 1: Start scheduler
//! cargo run --example ballista_scheduler
//!
//! # Terminal 2: Start executor
//! cargo run --example ballista_executor
//!
//! # Terminal 3: Run this client
//! cargo run --example ballista_client_map_partitions
//! ```
//!
//! For standalone testing without a cluster, see:
//!   cargo run --example datafusion_map_partitions

use ballista::prelude::{SessionConfigExt, SessionContextExt};
use ballista_extensions::{
    codec::extension::{ExtendedBallistaLogicalCodec, ExtendedBallistaPhysicalCodec},
    dataframe::map_partitions::DataFrameMapPartitionsExt,
};
use datafusion::{
    common::Result,
    execution::SessionStateBuilder,
    prelude::{SessionConfig, SessionContext},
};
use std::sync::Arc;

/// Embed UDF binaries at compile time.
/// These are real compiled files produced by build_udfs.sh:
///   - double_values.wasm  (173 bytes) — WASM module exporting process_batch/open/close
///   - libadd_hundred.so   (15KB)     — Native shared library exporting mp_open/mp_process_batch/mp_close
const WASM_DOUBLE_VALUES: &[u8] = include_bytes!("../udfs/double_values.wasm");
const SO_ADD_HUNDRED: &[u8] = include_bytes!("../udfs/libadd_hundred.so");

/// # Custom Ballista Client with `map_partitions` support
///
/// Connects to a remote Ballista cluster and applies user-defined
/// partition-level transformations using WASM or native shared library functions.
#[tokio::main]
async fn main() -> Result<()> {
    let _ = env_logger::builder()
        .filter_level(log::LevelFilter::Info)
        .is_test(true)
        .try_init();

    // Configure Ballista session with custom extension codecs for MapPartitions
    let config = SessionConfig::new_with_ballista()
        .with_ballista_logical_extension_codec(Arc::new(ExtendedBallistaLogicalCodec::default()))
        .with_ballista_physical_extension_codec(Arc::new(ExtendedBallistaPhysicalCodec::default()));

    let state = SessionStateBuilder::new()
        .with_config(config)
        .with_default_features()
        .build();

    // Connect to remote Ballista cluster
    let ctx =
        SessionContext::remote_with_state("df://localhost:50050", state).await?;

    println!("=== mapPartitions Example: Cluster Mode (Ballista Distributed) ===\n");
    println!("[info] Embedded UDFs:");
    println!("       WASM: double_values.wasm ({} bytes)", WASM_DOUBLE_VALUES.len());
    println!("       SO:   libadd_hundred.so ({} bytes)", SO_ADD_HUNDRED.len());
    println!();

    // Read data from parquet files (cluster storage)
    let df = ctx.read_parquet("data/", Default::default()).await?;

    println!("--- Original data from cluster ---");
    df.clone().show().await?;
    println!();

    // -----------------------------------------------------------------------
    // Example 1: Apply WASM-based transformation on distributed data
    //
    // The WASM binary is serialized via Protobuf as part of the MapPartitions
    // logical plan node. The scheduler distributes the physical plan to executors.
    // Each executor receives the binary, instantiates WasmPartitionProcessor,
    // and calls open() → process_batch() → close() per partition.
    // -----------------------------------------------------------------------
    println!("[Example 1] Distributed map_partitions — WASM mode");
    let wasm_binary = WASM_DOUBLE_VALUES.to_vec();
    let df_wasm = df
        .clone()
        .map_partitions("distributed_wasm_transform", wasm_binary, "wasm")?;

    println!("--- After distributed map_partitions (WASM mode: ×2 + 'wasm_' prefix) ---");
    df_wasm.show().await?;
    println!();

    // -----------------------------------------------------------------------
    // Example 2: Apply native (.so) based transformation on distributed data
    //
    // The SO binary travels over gRPC to each executor. SoProcessor loads it
    // via libloading and executes mp_open / mp_process_batch / mp_close in
    // each partition's context. This provides near-native performance for
    // compute-intensive user-defined functions.
    // -----------------------------------------------------------------------
    println!("[Example 2] Distributed map_partitions — SO (Native) mode");
    let so_binary = SO_ADD_HUNDRED.to_vec();
    let df_so =
        df.map_partitions("distributed_native_transform", so_binary, "so")?;

    println!("--- After distributed map_partitions (SO mode: +100 + 'native_' prefix) ---");
    df_so.show().await?;
    println!();

    println!("=== Cluster mapPartitions examples completed! ===");

    Ok(())
}
