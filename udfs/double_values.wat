;; ============================================================================
;; mapPartitions WASM UDF — Double numeric values, prefix strings with "wasm_"
;;
;; This module implements a partition-level transformation function that can be
;; loaded by the WasmPartitionProcessor at runtime.
;;
;; Compile: wat2wasm udfs/double_values.wat -o udfs/double_values.wasm
;; ============================================================================

(module
  ;; Import memory from the host (DataFusion provides linear memory)
  (import "env" "memory" (memory 1))

  ;; Import the host function to allocate output buffer
  (import "env" "alloc_output" (func $alloc_output (param i32) (result i32)))

  ;; Import the host function to finalize and return output
  (import "env" "emit_output" (func $emit_output (param i32) (param i32) (result i32)))

  ;; ---------------------------------------------------------------------------
  ;; Main entry point: process a single batch of data
  ;;
  ;; Parameters (passed via memory):
  ;;   - input_ptr: pointer to Arrow IPC-encoded RecordBatch in linear memory
  ;;   - input_len: length of input data in bytes
  ;;
  ;; Returns:
  ;;   - Output handle containing Arrow IPC-encoded result RecordBatch(s)
  ;; ---------------------------------------------------------------------------
  (func (export "process_batch") (param $input_ptr i32) (param $input_len i32) (result i32)

    ;; In a full implementation:
    ;; 1. Parse Arrow IPC flatbuffer at input_ptr
    ;; 2. For each row, apply transformation:
    ;;    - Numeric columns: multiply by 2
    ;;    - String columns: prepend "wasm_" prefix
    ;; 3. Encode result as Arrow IPC
    ;; 4. Call emit_output(result_ptr, result_len)
    ;; 5. Return status code

    ;; For demo: return success (0 = ok)
    ;; Actual processing would be done here using WebAssembly instructions
    i32.const 0
  )

  ;; Optional: schema query — return output schema definition
  (func (export "get_output_schema") (param $input_schema_ptr i32) (param $input_schema_len i32) (result i32)
    ;; Return same schema as input (pass-through for demo)
    i32.const 0
  )

  ;; Optional: open hook — called once per partition before processing
  (func (export "open") (param $schema_ptr i32) (param $schema_len i32) (result i32)
    ;; Initialize any per-partition state (e.g., RNG seed, counters)
    i32.const 0
  )

  ;; Optional: close hook — called once per partition after all batches processed
  (func (export "close") (result i32)
    ;; Cleanup resources
    i32.const 0
  )

  ;; Memory export for host inspection
  (export "memory" (memory 0))
)
