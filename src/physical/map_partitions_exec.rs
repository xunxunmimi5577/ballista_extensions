//! Physical execution plan node for `MapPartitionsExec`.
//!
//! This operator applies a user-defined partition-level function to each
//! partition of data, supporting both WASM and native .so function binaries.
use datafusion::error::DataFusionError;
use datafusion::physical_plan::{
    stream::RecordBatchReceiverStreamBuilder, DisplayAs, ExecutionPlan,
};
use futures_util::stream::StreamExt;
use std::sync::Arc;

use crate::{
    logical::map_partitions_extension::FuncType,
    processor::{PartitionProcessor, SoPartitionProcessor, WasmPartitionProcessor},
};

/// Physical execution plan for the MapPartitions operator.
///
/// For each partition:
/// 1. Creates a PartitionProcessor (WASM or SO) from the binary
/// 2. Calls open() for initialization
/// 3. Iterates over all batches in the partition, calling process_batch() on each
/// 4. Calls close() for cleanup
#[derive(Debug)]
pub struct MapPartitionsExec {
    /// Function name identifier
    pub func_name: String,
    /// Binary content of the function (.wasm or .so)
    pub func_binary: Vec<u8>,
    /// Type of function: "wasm" or "so"
    pub func_type: String,
    /// Input physical plan
    pub input: Arc<dyn ExecutionPlan>,
}

impl MapPartitionsExec {
    pub fn new(
        func_name: String,
        func_binary: Vec<u8>,
        func_type: String,
        input: Arc<dyn ExecutionPlan>,
    ) -> Self {
        Self {
            func_name,
            func_binary,
            func_type,
            input,
        }
    }

    /// Create the appropriate PartitionProcessor based on func_type
    fn create_processor(&self) -> Result<Box<dyn PartitionProcessor>, DataFusionError> {
        match FuncType::from_str(&self.func_type)? {
            FuncType::Wasm => Ok(Box::new(WasmPartitionProcessor::new(
                self.func_name.clone(),
                self.func_binary.clone(),
            ))),
            FuncType::So => Ok(Box::new(SoPartitionProcessor::new(
                self.func_name.clone(),
                self.func_binary.clone(),
            ))),
        }
    }
}

impl DisplayAs for MapPartitionsExec {
    fn fmt_as(
        &self,
        _t: datafusion::physical_plan::DisplayFormatType,
        f: &mut std::fmt::Formatter,
    ) -> std::fmt::Result {
        write!(
            f,
            "MapPartitionsExec: func_name={}, func_type={}",
            self.func_name, self.func_type
        )
    }
}

impl ExecutionPlan for MapPartitionsExec {
    fn name(&self) -> &str {
        "MapPartitionsExec"
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn properties(&self) -> &datafusion::physical_plan::PlanProperties {
        self.input.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        let input = children
            .first()
            .ok_or(DataFusionError::Internal(
                "single input is expected".to_string(),
            ))?
            .clone();

        Ok(Arc::new(Self {
            input,
            func_name: self.func_name.clone(),
            func_binary: self.func_binary.clone(),
            func_type: self.func_type.clone(),
        }))
    }

    fn execute(
        &self,
        partition: usize,
        context: std::sync::Arc<datafusion::execution::TaskContext>,
    ) -> datafusion::error::Result<datafusion::execution::SendableRecordBatchStream> {
        let mut input_stream = self.input.execute(partition, context)?;

        // Create the processor based on type
        let mut processor = self.create_processor()?;

        let schema = input_stream.schema().clone();
        let mut downstream =
            RecordBatchReceiverStreamBuilder::new(schema.clone(), 4);
        let tx = downstream.tx();

        downstream.spawn(async move {
            // Initialize the processor with this partition's input schema
            if let Err(e) = processor.open(&schema).await {
                let _ = tx.send(Err(e)).await;
                return Ok(());
            }

            // Process each batch in this partition
            while let Some(batch_result) = input_stream.next().await {
                match batch_result {
                    Ok(batch) => match processor.process_batch(batch).await {
                        Ok(output_batches) => {
                            for out_batch in output_batches {
                                if tx.send(Ok(out_batch)).await.is_err() {
                                    break;
                                }
                            }
                        }
                        Err(e) => {
                            let _ = tx.send(Err(e)).await;
                            return Ok(());
                        }
                    },
                    Err(e) => {
                        let _ = tx.send(Err(e)).await;
                        return Ok(());
                    }
                }
            }

            // Close the processor (cleanup)
            if let Err(e) = processor.close().await {
                let _ = tx.send(Err(e)).await;
            }

            Ok(())
        });

        Ok(downstream.build())
    }
}
