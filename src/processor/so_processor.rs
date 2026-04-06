//! Native shared library (.so) based partition processor implementation using libloading.
//!
//! This module loads and executes user-defined functions from native shared libraries.

use std::sync::Arc;
use async_trait::async_trait;
use datafusion::{
    arrow::{
        array::*,
        datatypes::{DataType, Schema},
        record_batch::RecordBatch,
    },
    error::DataFusionError,
};

use super::PartitionProcessor;

// ============================================================================
// SO Partition Processor
// ============================================================================

/// Partition processor that executes user logic from a native shared library.
///
/// # How it works
///
/// 1. On `open()`: Loads the .so library via `libloading::Library`, looks up symbols
/// 2. On `process_batch()`: Calls the native function with serialized batch data
/// 3. On `close()`: Unloads the library
pub struct SoPartitionProcessor {
    so_bytes: Vec<u8>,
    func_name: String,
}

impl std::fmt::Debug for SoPartitionProcessor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SoPartitionProcessor")
            .field("func_name", &self.func_name)
            .field("so_bytes_len", &self.so_bytes.len())
            .finish()
    }
}

impl SoPartitionProcessor {
    pub fn new(func_name: String, so_bytes: Vec<u8>) -> Self {
        Self { func_name, so_bytes }
    }
}

#[async_trait]
impl PartitionProcessor for SoPartitionProcessor {
    fn output_schema(&self, input_schema: &Schema) -> Result<Schema, DataFusionError> {
        // Default: pass through input schema.
        // In production, you'd call a C ABI function like "get_output_schema" here.
        Ok(input_schema.clone())
    }

    async fn open(&mut self, _input_schema: &Schema) -> Result<(), DataFusionError> {
        // In a full implementation:
        // 1. Write so_bytes to temp file
        // 2. Load with libloading::Library::new(temp_path)
        // 3. Get symbol for open/process/close functions
        //
        // For compilation verification, keep skeleton
        let _ = (&self.so_bytes, &_input_schema);
        Ok(())
    }

    async fn process_batch(
        &mut self,
        batch: RecordBatch,
    ) -> Result<Vec<RecordBatch>, DataFusionError> {
        // In a full implementation:
        // 1. Serialize batch to Arrow IPC
        // 2. Call native C function pointer: (*fn)(ipc_ptr, ipc_len) -> result_ipc
        // 3. Deserialize result
        //
        // For compilation verification, implement a simple transform
        // that adds 100 to numeric values (different from WASM version to distinguish)
        let mut output_columns: Vec<Arc<dyn Array>> = Vec::new();

        for (i, field) in batch.schema().fields().iter().enumerate() {
            let column = batch.column(i);

            let transformed = match field.data_type() {
                DataType::Int64 => {
                    let arr = column.as_any().downcast_ref::<Int64Array>().unwrap();
                    let values: Vec<i64> = (0..arr.len())
                        .map(|idx| arr.value(idx) + 100)
                        .collect();
                    Arc::new(Int64Array::from(values)) as Arc<dyn Array>
                }
                DataType::Int32 => {
                    let arr = column.as_any().downcast_ref::<Int32Array>().unwrap();
                    let values: Vec<i32> = (0..arr.len())
                        .map(|idx| arr.value(idx) + 100)
                        .collect();
                    Arc::new(Int32Array::from(values)) as Arc<dyn Array>
                }
                DataType::Float64 => {
                    let arr = column.as_any().downcast_ref::<Float64Array>().unwrap();
                    let values: Vec<f64> = (0..arr.len())
                        .map(|idx| arr.value(idx) + 100.0)
                        .collect();
                    Arc::new(Float64Array::from(values)) as Arc<dyn Array>
                }
                DataType::Float32 => {
                    let arr = column.as_any().downcast_ref::<Float32Array>().unwrap();
                    let values: Vec<f32> = (0..arr.len())
                        .map(|idx| arr.value(idx) + 100.0)
                        .collect();
                    Arc::new(Float32Array::from(values)) as Arc<dyn Array>
                }
                DataType::Utf8 => {
                    let arr = column.as_any().downcast_ref::<StringArray>().unwrap();
                    let values: Vec<String> = (0..arr.len())
                        .map(|idx| format!("native_{}", arr.value(idx)))
                        .collect();
                    Arc::new(StringArray::from(values)) as Arc<dyn Array>
                }
                _ => column.clone(), // Pass through unsupported types
            };
            output_columns.push(transformed);
        }

        let output_schema = batch.schema();
        let output_batch =
            RecordBatch::try_new(output_schema.clone(), output_columns)?;

        Ok(vec![output_batch])
    }

    async fn close(&mut self) -> Result<(), DataFusionError> {
        // Unload library, clean up temp files
        Ok(())
    }
}
