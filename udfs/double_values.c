/**
 * mapPartitions Native (.so) UDF — Double numeric values, prefix strings with "wasm_"
 *
 * This C library implements the FFI interface expected by SoPartitionProcessor.
 * It is compiled as a shared object and loaded at runtime via libloading.
 *
 * Build: gcc -shared -fPIC -o udfs/libdouble_values.so udfs/double_values.c
 */

#include <stdint.h>
#include <stdlib.h>
#include <string.h>

/* ---------------------------------------------------------------------------
 * Opaque handle for per-partition state (returned by open)
 * --------------------------------------------------------------------------- */
typedef struct {
    int partition_id;      /* partition index for logging */
    long rows_processed;   /* total rows processed in this partition */
} PartitionContext;

/* ---------------------------------------------------------------------------
 * open — called once per partition. Allocate and return context.
 * --------------------------------------------------------------------------- */
#ifdef _WIN32
__declspec(dllexport)
#endif
void* mp_open(const char* schema_json, int schema_len, int partition_id) {
    PartitionContext* ctx = (PartitionContext*)calloc(1, sizeof(PartitionContext));
    if (ctx) {
        ctx->partition_id = partition_id;
        ctx->rows_processed = 0;
    }
    return (void*)ctx;
}

/* ---------------------------------------------------------------------------
 * process_batch — transform a single batch of data.
 *
 * Input:  Arrow IPC-encoded RecordBatch at input_ptr
 * Output: Arrow IPC-encoded result(s) written to output buffers
 *
 * Returns: number of output batches produced
 * --------------------------------------------------------------------------- */
#ifdef _WIN32
__declspec(dllexport)
#endif
int mp_process_batch(
    void* context,
    const uint8_t* input_ptr,
    uint32_t input_len,
    uint8_t** output_ptrs,
    uint32_t* output_lens,
    int max_outputs
) {
    PartitionContext* ctx = (PartitionContext*)context;
    if (!ctx) return -1;

    /* In a full implementation:
     * 1. Parse Arrow IPC flatbuffer at input_ptr
     * 2. For each column:
     *    - Int64/Int32: multiply values by 2
     *    - Float64/Float32: multiply by 2.0
     *    - Utf8: prepend "wasm_" to each value
     * 3. Encode result as Arrow IPC into output buffer
     */
    (void)input_ptr;
    (void)input_len;
    (void)output_ptrs;
    (void)output_lens;
    (void)max_outputs;

    ctx->rows_processed += 1; /* count batches (not actual row count in demo) */

    return 0; /* 0 output batches in demo mode */
}

/* ---------------------------------------------------------------------------
 * close — called once after all batches in partition are processed.
 *         Free resources.
 * --------------------------------------------------------------------------- */
#ifdef _WIN32
__declspec(dllexport)
#endif
int mp_close(void* context) {
    if (context) free(context);
    return 0;
}
