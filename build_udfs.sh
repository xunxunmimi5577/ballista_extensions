#!/bin/bash
# ============================================================================
# Build script for mapPartitions UDF binaries (WASM and native .so)
#
# Produces:
#   udfs/double_values.wasm    — WASM: numeric*2, string "wasm_" prefix
#   udfs/add_hundred.wasm      — WASM: numeric+100, string "native_" prefix
#   udfs/libdouble_values.so   — Native: numeric*2, string "wasm_" prefix
#   udfs/libadd_hundred.so     — Native: numeric+100, string "native_" prefix
#
# Usage:
#   cd ballista_extensions && bash build_udfs.sh
# ============================================================================

set -e

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
UDF_DIR="$SCRIPT_DIR/udfs"

echo "=== Building UDFs ==="
mkdir -p "$UDF_DIR"

# ---------------------------------------------------------------------------
# 1. Build WASM modules from WebAssembly Text (.wat) format
# ---------------------------------------------------------------------------
echo ""
echo "[1/4] Compiling double_values.wat -> double_values.wasm ..."
wat2wasm "$UDF_DIR/double_values.wat" -o "$UDF_DIR/double_values.wasm" --enable-threads
echo "       OK: $(wc -c < "$UDF_DIR/double_values.wasm") bytes"

echo "[2/4] Compiling add_hundred.wat -> add_hundred.wasm ..."
wat2wasm "$UDF_DIR/add_hundred.wat" -o "$UDF_DIR/add_hundred.wasm" --enable-threads
echo "       OK: $(wc -c < "$UDF_DIR/add_hundred.wasm") bytes"

# ---------------------------------------------------------------------------
# 2. Build native shared libraries from C source
# ---------------------------------------------------------------------------
echo "[3/4] Compiling double_values.c -> libdouble_values.so ..."
gcc -shared -fPIC -O2 -o "$UDF_DIR/libdouble_values.so" "$UDF_DIR/double_values.c"
echo "       OK: $(wc -c < "$UDF_DIR/libdouble_values.so") bytes"

echo "[4/4] Compiling add_hundred.c -> libadd_hundred.so ..."
gcc -shared -fPIC -O2 -o "$UDF_DIR/libadd_hundred.so" "$UDF_DIR/add_hundred.c"
echo "       OK: $(wc -c < "$UDF_DIR/libadd_hundred.so") bytes"

# ---------------------------------------------------------------------------
# Summary
# ---------------------------------------------------------------------------
echo ""
echo "=== Build Complete ==="
echo ""
ls -lh "$UDF_DIR"/*.wasm "$UDF_DIR"/*.so 2>/dev/null | awk '{print "  " $NF " (" $5 ")"}'
echo ""
echo "Usage in examples:"
echo '  let wasm_bytes = std::fs::read("udfs/double_values.wasm")?;'
echo '  df.map_partitions("double", wasm_bytes, "wasm")?;'
echo ''
echo '  let so_bytes = std::fs::read("udfs/libadd_hundred.so")?;'
echo '  df.map_partitions("add100", so_bytes, "so")?;'
