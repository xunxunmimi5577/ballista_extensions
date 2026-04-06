//! DataFrame extension exposing `map_partitions` method.

use std::sync::Arc;

use datafusion::{
    error::DataFusionError,
    logical_expr::{Extension, LogicalPlan},
    prelude::DataFrame,
};

use crate::logical::map_partitions_extension::MapPartitions;

pub trait DataFrameMapPartitionsExt {
    /// Apply a user-defined partition-level transformation function to each partition.
    ///
    /// Similar to Spark's `mapPartitions`, this allows applying a function that operates
    /// on entire partitions rather than individual rows. The function is provided as
    /// a compiled binary (WASM or native shared library).
    ///
    /// # Arguments
    ///
    /// * `func_name` - A name identifying this function (for debugging/registry lookup)
    /// * `func_binary` - The raw bytes of the function binary (.wasm or .so file content)
    /// * `func_type` - The type of binary: `"wasm"` or `"so"`
    ///
    /// # Example
    ///
    /// ```ignore
    /// // Load WASM binary from file
    /// let wasm_bytes = std::fs::read("my_transform.wasm")?;
    /// let df = df.map_partitions("my_transform", wasm_bytes, "wasm")?;
    /// ```
    fn map_partitions(
        self,
        func_name: &str,
        func_binary: Vec<u8>,
        func_type: &str,
    ) -> datafusion::error::Result<DataFrame>;
}

impl DataFrameMapPartitionsExt for DataFrame {
    fn map_partitions(
        self,
        func_name: &str,
        func_binary: Vec<u8>,
        func_type: &str,
    ) -> datafusion::error::Result<DataFrame> {
        if func_name.is_empty() {
            return Err(DataFusionError::Configuration(
                "func_name must not be empty".to_string(),
            ));
        }

        if !matches!(func_type, "wasm" | "so") {
            return Err(DataFusionError::Configuration(
                format!("func_type must be 'wasm' or 'so', got '{}'", func_type),
            ));
        }

        if func_binary.is_empty() {
            return Err(DataFusionError::Configuration(
                "func_binary must not be empty".to_string(),
            ));
        }

        let (state, input) = self.into_parts();

        let node = Arc::new(MapPartitions {
            func_name: func_name.to_string(),
            func_binary,
            func_type: func_type.to_string(),
            input,
        });
        let extension = Extension { node };
        let plan = LogicalPlan::Extension(extension);

        Ok(DataFrame::new(state, plan))
    }
}
