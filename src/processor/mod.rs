//! Partition processor trait and implementations.
//!
//! This module defines the core abstraction for user-defined partition-level
//! transformations, with two implementations:
//! - **WASM**: Functions compiled to WebAssembly via wasmtime
//! - **SO (Native)**: Functions compiled as native shared libraries loaded via libloading

use std::fmt::Debug;
use async_trait::async_trait;
use datafusion::{
    arrow::{datatypes::Schema, record_batch::RecordBatch},
    error::DataFusionError,
};

/// A user-defined partition processor that can transform entire partitions of data.
///
/// This trait models Spark's `mapPartitions` semantics:
/// - `open()` is called once per partition (for resource initialization)
/// - `process_batch()` is called for each RecordBatch in the partition
/// - `close()` is called once when the partition is done (for cleanup)
///
/// Implementations can produce 0, 1, or many output batches per input batch,
/// enabling flexible transformations including filtering, mapping, flat-mapping, etc.
#[async_trait]
pub trait PartitionProcessor: Send + Sync + Debug + 'static {
    /// Returns the output schema after applying this processor.
    ///
    /// The output schema may differ from the input schema (e.g., adding/removing columns).
    fn output_schema(&self, input_schema: &Schema) -> Result<Schema, DataFusionError>;

    /// Called once before processing any batches in a partition.
    ///
    /// Use this for initializing resources like database connections,
    /// loading ML models, opening files, etc.
    async fn open(&mut self, input_schema: &Schema) -> Result<(), DataFusionError>;

    /// Process a single batch within a partition.
    ///
    /// Returns zero or more output batches. Returning an empty vec means
    /// all rows from this batch are filtered out. Returning multiple batches
    /// enables flat-map semantics.
    async fn process_batch(
        &mut self,
        batch: RecordBatch,
    ) -> Result<Vec<RecordBatch>, DataFusionError>;

    /// Called once after all batches in a partition have been processed.
    ///
    /// Use this for cleanup: closing connections, releasing resources, etc.
    async fn close(&mut self) -> Result<(), DataFusionError>;
}

pub mod wasm_processor;
pub mod so_processor;

pub use wasm_processor::WasmPartitionProcessor;
pub use so_processor::SoPartitionProcessor;
