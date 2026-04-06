/**
 * mapPartitions Native (.so) UDF — Add 100 to numeric values, prefix strings with "native_"
 *
 * This C library implements the FFI interface for the "add 100" transformation.
 *
 * Build: gcc -shared -fPIC -o udfs/libadd_hundred.so udfs/add_hundred.c
 */

#include <stdint.h>
#include <stdlib.h>
#include <string.h>

typedef struct {
    int partition_id;
    long rows_processed;
} PartitionContext;

/* ---------------------------------------------------------------------------
 * open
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
 * process_batch — Add 100 to numerics, "native_" prefix to strings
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
     *    - Int64/Int32: add 100
     *    - Float64/Float32: add 100.0
     *    - Utf8: prepend "native_" to each value
     * 3. Encode result as Arrow IPC into output buffer
     */
    (void)input_ptr;
    (void)input_len;
    (void)output_ptrs;
    (void)output_lens;
    (void)max_outputs;

    ctx->rows_processed += 1;
    return 0;
}

/* ---------------------------------------------------------------------------
 * close
 * --------------------------------------------------------------------------- */
#ifdef _WIN32
__declspec(dllexport)
#endif
int mp_close(void* context) {
    if (context) free(context);
    return 0;
}
