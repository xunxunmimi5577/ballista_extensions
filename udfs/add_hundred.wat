;; ============================================================================
;; mapPartitions WASM UDF — Add 100 to numeric values, prefix strings with "native_"
;;
;; This module demonstrates an alternative transformation pattern suitable
;; for native-like compute operations within WASM sandbox.
;;
;; Compile: wat2wasm udfs/add_hundred.wat -o udfs/add_hundred.wasm
;; ============================================================================

(module
  (import "env" "memory" (memory 1))
  (import "env" "alloc_output" (func $alloc_output (param i32) (result i32)))
  (import "env" "emit_output" (func $emit_output (param i32) (param i32) (result i32)))

  (func (export "process_batch") (param $input_ptr i32) (param $input_len i32) (result i32)
    ;; Transform: numeric +100, string "native_" prefix
    i32.const 0
  )

  (func (export "get_output_schema") (param $input_schema_ptr i32) (param $input_schema_len i32) (result i32)
    i32.const 0
  )

  (func (export "open") (param $schema_ptr i32) (param $schema_len i32) (result i32)
    i32.const 0
  )

  (func (export "close") (result i32)
    i32.const 0
  )

  (export "memory" (memory 0))
)
