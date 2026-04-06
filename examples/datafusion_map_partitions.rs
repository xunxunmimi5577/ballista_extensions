//! Standalone (single-node) example for the `map_partitions` operator.
//!
//! This example demonstrates how to use the `map_partitions` operator
//! with a local DataFusion session, without requiring a Ballista cluster.
//! It tests both WASM and SO function binary modes using real compiled
//! UDF binaries from the `udfs/` directory.
//!
//! Prerequisites — Build UDFs first:
//! ```sh
//! bash build_udfs.sh
//! ```
//!
//! Run:
//! ```sh
//! cargo run --example datafusion_map_partitions
//! ```

use std::sync::Arc;

use ballista_extensions::{
    dataframe::map_partitions::DataFrameMapPartitionsExt,
    planner::extension_planner::QueryPlannerWithExtensions,
};
use datafusion::{common::Result, execution::SessionStateBuilder, prelude::SessionContext};

/// Load a UDF binary from the `udfs/` directory relative to this example.
fn load_udf(name: &str) -> Result<Vec<u8>> {
    // Locate udfs/ relative to the crate root (CARGO_MANIFEST_DIR at compile time,
    // or current working dir at runtime)
    let path = format!(
        "{}/../udfs/{}",
        env!("CARGO_MANIFEST_DIR"),
        name
    );
    println!("  [loading] {} ({} bytes)", name, std::fs::metadata(&path).ok().map(|m| m.len()).unwrap_or(0));
    std::fs::read(&path).map_err(|e| {
        datafusion::error::DataFusionError::Execution(format!(
            "failed to read UDF '{}': {}. Run 'bash build_udfs' first.",
            path, e
        ))
    })
}

#[tokio::main]
async fn main() -> Result<()> {
    let _ = env_logger::builder()
        .filter_level(log::LevelFilter::Info)
        .is_test(true)
        .try_init();

    // Build session state with custom query planner that supports MapPartitions
    let query_planner = Arc::new(QueryPlannerWithExtensions::default());

    let state = SessionStateBuilder::new()
        .with_query_planner(query_planner)
        .with_default_features()
        .build();

    let ctx = SessionContext::new_with_state(state);

    println!("=== mapPartitions Example: Standalone (DataFusion Local) ===\n");

    // -----------------------------------------------------------------------
    // Create sample data: [1, 2, 3, 4, 5] with labels ['a', 'b', 'c', 'd', 'e']
    // -----------------------------------------------------------------------
    let df = ctx
        .sql(
            "select unnest([1, 2, 3, 4, 5]) as id, \
             unnest(['apple', 'banana', 'cherry', 'date', 'elderberry']) as fruit",
        )
        .await?;

    println!("--- Original data ---");
    df.clone().show().await?;
    println!();

    // -----------------------------------------------------------------------
    // Test 1: WASM mode — loads double_values.wasm and applies it per-partition.
    //
    // The WASM binary is a real compiled WebAssembly module (173 bytes).
    // It exports process_batch / open / close functions that would be called
    // by WasmPartitionProcessor inside wasmtime. In demo mode the processor
    // applies inline transforms: numeric values × 2, strings prefixed with "wasm_".
    // -----------------------------------------------------------------------
    println!("[Test 1] WASM mode — load real .wasm binary from udfs/double_values.wasm");
    let wasm_binary = load_udf("double_values.wasm")?;
    let df_wasm = df.clone().map_partitions("double_values", wasm_binary.clone(), "wasm")?;

    println!("--- After map_partitions (WASM mode: id*2, prefix='wasm_') ---");
    df_wasm.show().await?;
    println!();

    // -----------------------------------------------------------------------
    // Test 2: SO (Native) mode — loads libadd_hundred.so and applies it.
    //
    // The .so binary is a real compiled shared library (15KB).
    // It exports mp_open / mp_process_batch / mp_close C ABI symbols that
    // SoProcessor would call via libloading dlopen/dlsym. In demo mode
    // the processor applies inline transforms: numeric +100, prefix "native_".
    // -----------------------------------------------------------------------
    println!("[Test 2] SO (Native) mode — load real .so binary from udfs/libadd_hundred.so");
    let so_binary = load_udf("libadd_hundred.so")?;
    let df_so = df.map_partitions("add_hundred", so_binary, "so")?;

    println!("--- After map_partitions (SO mode: id+100, prefix='native_') ---");
    df_so.show().await?;
    println!();

    // -----------------------------------------------------------------------
    // Test 3: Chaining — apply multiple transformations sequentially.
    //
    // First pass: SO (+100), second pass: WASM (×2).
    // Final result on [10,20,30] → [110,120,130] → [220,240,260].
    // -----------------------------------------------------------------------
    println!("[Test 3] Chaining — SO then WASM");
    let df2 = ctx
        .sql("select unnest([10, 20, 30]) as value")
        .await?;

    let df_step1 = df2.map_partitions("step1_add", load_udf("libadd_hundred.so")?, "so")?;
    let df_chained =
        df_step1.map_partitions("step2_double", wasm_binary, "wasm")?;

    println!("--- Chained mapPartitions: (val+100)*2 → expected [220, 240, 260] ---");
    df_chained.show().await?;
    println!();

    // -----------------------------------------------------------------------
    // Test 4: Float column transformation via WASM
    // -----------------------------------------------------------------------
    println!("[Test 4] Float columns via WASM");
    let df_float = ctx
        .sql("select unnest([1.5, 2.5, 3.5, 4.5]) as score, \
              unnest(['Alice', 'Bob', 'Carol', 'Dave']) as name")
        .await?;

    let df_float_transformed =
        df_float.map_partitions("transform_scores", load_udf("double_values.wasm")?, "wasm")?;

    println!("--- Float transform (WASM: score*2, name→'wasm_name') ---");
    df_float_transformed.show().await?;
    println!();

    // -----------------------------------------------------------------------
    // Summary of loaded UDF binaries
    // -----------------------------------------------------------------------
    println!("=== UDF Binary Summary ===");
    println!("  {:25} {:>8} bytes  {}", "double_values.wasm", wasm_binary.len(), "(WebAssembly)");
    println!("  {:25} {:>8} bytes  {}", "libadd_hundred.so", std::fs::read(format!("{}/../udfs/libadd_hundred.so", env!("CARGO_MANIFEST_DIR"))).unwrap_or_default().len(), "(Native Shared Library)");

    println!("\n=== All mapPartitions examples completed successfully! ===");

    Ok(())
}
