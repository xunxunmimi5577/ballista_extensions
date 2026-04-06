//! Logical plan node for the `mapPartitions` operator.
//!
//! This implements a custom logical plan extension that applies a user-defined
//! function (provided as WASM or native .so binary) to each partition of data,
//! similar to Spark's `mapPartitions`.

use std::{hash::Hash, vec};

use datafusion::{
    common::DFSchemaRef,
    error::DataFusionError,
    logical_expr::{LogicalPlan, UserDefinedLogicalNodeCore},
};

/// The type of function binary
#[derive(Debug, Clone, PartialEq, PartialOrd)]
pub enum FuncType {
    /// WebAssembly binary (.wasm)
    Wasm,
    /// Native shared object library (.so)
    So,
}

impl std::fmt::Display for FuncType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            FuncType::Wasm => write!(f, "wasm"),
            FuncType::So => write!(f, "so"),
        }
    }
}

/// Try to parse a string into a FuncType
impl FuncType {
    pub fn from_str(s: &str) -> Result<Self, DataFusionError> {
        match s {
            "wasm" => Ok(FuncType::Wasm),
            "so" => Ok(FuncType::So),
            _ => Err(DataFusionError::Configuration(
                format!("unsupported func_type '{}', expected 'wasm' or 'so'", s),
            )),
        }
    }
}

/// Custom logical plan node for mapPartitions.
///
/// This node represents applying a user-defined partition-level transformation
/// function to each partition of the input data. The function is provided as
/// a WASM or native shared library binary.
#[derive(Debug, Clone, PartialEq, PartialOrd)]
pub struct MapPartitions {
    /// Name identifying this function (for debugging/registry)
    pub func_name: String,
    /// Binary content of the function (wasm bytes or so file bytes)
    pub func_binary: Vec<u8>,
    /// Type of the function binary ("wasm" or "so")
    pub func_type: String,
    /// Input logical plan
    pub input: LogicalPlan,
}

impl Hash for MapPartitions {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.func_name.hash(state);
        self.func_binary.hash(state);
        self.func_type.hash(state);
        self.input.hash(state);
    }
}

impl Eq for MapPartitions {}

impl MapPartitions {
    pub fn new(
        func_name: String,
        func_binary: Vec<u8>,
        func_type: String,
        input: LogicalPlan,
    ) -> Self {
        Self {
            func_name,
            func_binary,
            func_type,
            input,
        }
    }
}

impl UserDefinedLogicalNodeCore for MapPartitions {
    fn name(&self) -> &str {
        "MapPartitions"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.input]
    }

    fn schema(&self) -> &DFSchemaRef {
        // Schema is determined at execution time by the UDF itself.
        // For now we inherit from input; if output schema differs,
        // it will be handled in the physical executor.
        self.input.schema()
    }

    fn expressions(&self) -> Vec<datafusion::prelude::Expr> {
        vec![]
    }

    fn fmt_for_explain(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_fmt(format_args!(
            "MapPartitions: func_name={}, func_type={}",
            self.func_name, self.func_type
        ))?;
        Ok(())
    }

    fn with_exprs_and_inputs(
        &self,
        _exprs: Vec<datafusion::prelude::Expr>,
        inputs: Vec<LogicalPlan>,
    ) -> datafusion::error::Result<Self> {
        Ok(Self {
            func_name: self.func_name.clone(),
            func_binary: self.func_binary.clone(),
            func_type: self.func_type.clone(),
            input: inputs
                .first()
                .ok_or(DataFusionError::Plan("expected single input".to_string()))?
                .clone(),
        })
    }
}
