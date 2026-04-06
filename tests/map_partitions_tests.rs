//! Comprehensive tests for the mapPartitions operator.
//!
//! Covers:
//! - Standalone execution (single-node / local) for both WASM and SO modes
//! - Logical plan round-trip serialization/deserialization
//! - Physical plan round-trip serialization/deserialization
//! - Input validation and error handling

#[cfg(test)]
mod test {
    use std::sync::Arc;

    use datafusion::{
        assert_batches_eq,
        execution::SessionStateBuilder,
        physical_plan::displayable,
        prelude::SessionContext,
    };
    use datafusion_proto::bytes::{
        logical_plan_from_bytes_with_extension_codec, logical_plan_to_bytes_with_extension_codec,
        physical_plan_from_bytes_with_extension_codec, physical_plan_to_bytes_with_extension_codec,
    };

    use ballista_extensions::{
        codec::extension::{ExtendedBallistaLogicalCodec, ExtendedBallistaPhysicalCodec},
        dataframe::{map_partitions::DataFrameMapPartitionsExt, sample::DataFrameExt},
        planner::extension_planner::QueryPlannerWithExtensions,
    };

    // =========================================================================
    // Helper: create a SessionContext with extension support
    // =========================================================================

    fn context() -> SessionContext {
        let query_planner = Arc::new(QueryPlannerWithExtensions::default());

        let state = SessionStateBuilder::new()
            .with_query_planner(query_planner)
            .with_default_features()
            .build();

        SessionContext::new_with_state(state)
    }

    /// Dummy binary content to simulate a .wasm or .so file.
    /// In real usage this would be actual compiled function binary bytes.
    fn dummy_func_binary() -> Vec<u8> {
        b"dummy_function_binary_content_for_map_partitions".to_vec()
    }

    // =========================================================================
    // 1. WASM Version: Standalone Execution Tests (Single-Node)
    // =========================================================================

    #[tokio::test]
    async fn wasm_should_execute_map_partitions_doubles_numeric() -> datafusion::error::Result<()> {
        let ctx = context();
        // Create input data: [1, 2, 3, 4, 5]
        let df = ctx
            .sql("select unnest([1, 2, 3, 4, 5]) as id, unnest(['a', 'b', 'c', 'd', 'e']) as name")
            .await?;

        // Apply mapPartitions with WASM processor (should double numeric values)
        let result = df
            .map_partitions("double_values", dummy_func_binary(), "wasm")?
            .collect()
            .await?;

        // Expected: ids doubled [2, 4, 6, 8, 10], names prefixed with "wasm_"
        let expected = vec![
            "+----+--------+",
            "| id | name   |",
            "+----+--------+",
            "| 2  | wasm_a |",
            "| 4  | wasm_b |",
            "| 6  | wasm_c |",
            "| 8  | wasm_d |",
            "| 10 | wasm_e |",
            "+----+--------+",
        ];

        assert_batches_eq!(expected, &result);
        Ok(())
    }

    #[tokio::test]
    async fn wasm_should_handle_float_columns() -> datafusion::error::Result<()> {
        let ctx = context();
        let df = ctx
            .sql("select unnest([1.5, 2.5, 3.5]) as val")
            .await?;

        let result = df
            .map_partitions("double_float", dummy_func_binary(), "wasm")?
            .collect()
            .await?;

        let expected = vec![
            "+-----+",
            "| val |",
            "+-----+",
            "| 3.0 |",
            "| 5.0 |",
            "| 7.0 |",
            "+-----+",
        ];

        assert_batches_eq!(expected, &result);
        Ok(())
    }

    #[tokio::test]
    async fn wasm_should_preserve_row_count() -> datafusion::error::Result<()> {
        let ctx = context();
        let df = ctx
            .sql("select unnest(range(100)) as n")
            .await?;

        let result = df
            .map_partitions("identity_wasm", dummy_func_binary(), "wasm")?
            .aggregate(vec![], vec![datafusion::functions_aggregate::expr_fn::count(datafusion::prelude::lit(1))])?
            .collect()
            .await?;

        let expected = vec![
            "+-----------------+",
            "| count(Int32(1)) |",
            "+-----------------+",
            "| 100             |",
            "+-----------------+",
        ];
        assert_batches_eq!(expected, &result);

        Ok(())
    }

    // =========================================================================
    // 2. SO (Native) Version: Standalone Execution Tests (Single-Node)
    // =========================================================================

    #[tokio::test]
    async fn so_should_execute_map_partitions_adds_100() -> datafusion::error::Result<()> {
        let ctx = context();
        let df = ctx
            .sql("select unnest([1, 2, 3, 4, 5]) as id, unnest(['a', 'b', 'c', 'd', 'e']) as name")
            .await?;

        // Apply mapPartitions with SO processor (should add 100 to numeric values)
        let result = df
            .map_partitions("add_hundred", dummy_func_binary(), "so")?
            .collect()
            .await?;

        // Expected: ids + 100 [101, 102, 103, 104, 105], names prefixed with "native_"
        let expected = vec![
            "+-----+----------+",
            "| id  | name     |",
            "+-----+----------+",
            "| 101 | native_a |",
            "| 102 | native_b |",
            "| 103 | native_c |",
            "| 104 | native_d |",
            "| 105 | native_e |",
            "+-----+----------+",
        ];

        assert_batches_eq!(expected, &result);
        Ok(())
    }

    #[tokio::test]
    async fn so_should_handle_mixed_types() -> datafusion::error::Result<()> {
        let ctx = context();
        let df = ctx
            .sql(
                "select unnest([10, 20]) as i32_val, unnest([100L, 200L]) as i64_val, \
                 unnest([1.5, 2.5]) as f64_val, unnest(['x', 'y']) as str_val",
            )
            .await?;

        let result = df
            .map_partitions("mixed_types_so", dummy_func_binary(), "so")?
            .collect()
            .await?;

        // i32 += 100, i64 += 100, f64 += 100.0, str prefixed with "native_"
        let expected = vec![
            "+---------+---------+---------+----------+",
            "| i32_val | i64_val | f64_val | str_val  |",
            "+---------+---------+---------+----------+",
            "| 110     | 200     | 101.5   | native_x |",
            "| 120     | 300     | 102.5   | native_y |",
            "+---------+---------+---------+----------+",
        ];

        assert_batches_eq!(expected, &result);
        Ok(())
    }

    #[tokio::test]
    async fn so_should_preserve_row_count() -> datafusion::error::Result<()> {
        let ctx = context();
        let df = ctx
            .sql("select unnest(range(50)) as n")
            .await?;

        let result = df
            .map_partitions("identity_so", dummy_func_binary(), "so")?
            .aggregate(vec![], vec![datafusion::functions_aggregate::expr_fn::count(datafusion::prelude::lit(1))])?
            .collect()
            .await?;

        let expected = vec![
            "+-----------------+",
            "| count(Int32(1)) |",
            "+-----------------+",
            "| 50              |",
            "+-----------------+",
        ];
        assert_batches_eq!(expected, &result);

        Ok(())
    }

    // =========================================================================
    // 3. Input Validation Tests
    // =========================================================================

    #[tokio::test]
    async fn should_reject_empty_func_name() -> datafusion::error::Result<()> {
        let ctx = context();
        let df = ctx.sql("select 1 as a").await?;

        assert!(df.clone().map_partitions("", dummy_func_binary(), "wasm").is_err());
        assert!(df.clone().map_partitions("", dummy_func_binary(), "so").is_err());

        Ok(())
    }

    #[tokio::test]
    async fn should_reject_invalid_func_type() -> datafusion::error::Result<()> {
        let ctx = context();
        let df = ctx.sql("select 1 as a").await?;

        assert!(df
            .clone()
            .map_partitions("test_fn", dummy_func_binary(), "invalid_type")
            .is_err());
        assert!(df
            .clone()
            .map_partitions("test_fn", dummy_func_binary(), "dll")
            .is_err());
        assert!(df
            .clone()
            .map_partitions("test_fn", dummy_func_binary(), "dylib")
            .is_err());
        assert!(df.clone().map_partitions("test_fn", dummy_func_binary(), "").is_err());

        // Valid types should pass validation
        assert!(df.clone().map_partitions("test_fn", dummy_func_binary(), "wasm").is_ok());
        assert!(df.map_partitions("test_fn", dummy_func_binary(), "so").is_ok());

        Ok(())
    }

    #[tokio::test]
    async fn should_reject_empty_func_binary() -> datafusion::error::Result<()> {
        let ctx = context();
        let df = ctx.sql("select 1 as a").await?;

        assert!(df.clone().map_partitions("test_fn", vec![], "wasm").is_err());
        assert!(df.map_partitions("test_fn", vec![], "so").is_err());

        Ok(())
    }

    #[tokio::test]
    async fn should_accept_valid_inputs() -> datafusion::error::Result<()> {
        let ctx = context();
        let df = ctx.sql("select 1 as a").await?;

        // All valid combinations should pass
        assert!(df
            .clone()
            .map_partitions("my_wasm_fn", vec![0x00, 0x01], "wasm")
            .is_ok());
        assert!(
            df.map_partitions("my_native_fn", vec![0x00, 0x01, 0x02], "so")
                .is_ok()
        );

        Ok(())
    }

    // =========================================================================
    // 4. WASM Version: Logical Plan Round-Trip Tests
    // =========================================================================

    #[tokio::test]
    async fn wasm_should_round_trip_logical_plan() -> datafusion::error::Result<()> {
        let ctx = context();
        let codec = ExtendedBallistaLogicalCodec::default();

        let df = ctx
            .sql("select unnest([1, 2, 3]) as a")
            .await?;
        let result = df.map_partitions("wasm_test", dummy_func_binary(), "wasm")?;

        let plan = result.logical_plan();
        let bytes = logical_plan_to_bytes_with_extension_codec(&plan, &codec)?;
        let new_plan =
            logical_plan_from_bytes_with_extension_codec(&bytes, &ctx.task_ctx(), &codec)?;

        assert_eq!(
            plan, &new_plan,
            "Logical plan should survive round-trip through WASM codec"
        );

        Ok(())
    }

    #[tokio::test]
    async fn wasm_should_round_trip_logical_plan_with_larger_binary() -> datafusion::error::Result<()>
    {
        let ctx = context();
        let codec = ExtendedBallistaLogicalCodec::default();

        let large_binary: Vec<u8> = (0..=255u8).chain(0..=255u8).cycle().take(1024).collect(); // 1KB binary

        let df = ctx.sql("select 1 as a").await?;
        let result = df.map_partitions("large_wasm_fn", large_binary.clone(), "wasm")?;

        let plan = result.logical_plan();
        let bytes = logical_plan_to_bytes_with_extension_codec(&plan, &codec)?;
        let new_plan =
            logical_plan_from_bytes_with_extension_codec(&bytes, &ctx.task_ctx(), &codec)?;

        assert_eq!(plan, &new_plan);

        // Verify the binary content is preserved in the deserialized plan
        use ballista_extensions::logical::map_partitions_extension::MapPartitions;
        if let datafusion::logical_expr::LogicalPlan::Extension(ext) = &new_plan {
            if let Some(mp) = ext.node.as_any().downcast_ref::<MapPartitions>() {
                assert_eq!(mp.func_name, "large_wasm_fn");
                assert_eq!(mp.func_binary, large_binary);
                assert_eq!(mp.func_type, "wasm");
            } else {
                panic!("Expected MapPartitions node");
            }
        } else {
            panic!("Expected Extension node");
        }

        Ok(())
    }

    // =========================================================================
    // 5. SO Version: Logical Plan Round-Trip Tests
    // =========================================================================

    #[tokio::test]
    async fn so_should_round_trip_logical_plan() -> datafusion::error::Result<()> {
        let ctx = context();
        let codec = ExtendedBallistaLogicalCodec::default();

        let df = ctx
            .sql("select unnest([1, 2, 3]) as a")
            .await?;
        let result = df.map_partitions("native_test", dummy_func_binary(), "so")?;

        let plan = result.logical_plan();
        let bytes = logical_plan_to_bytes_with_extension_codec(&plan, &codec)?;
        let new_plan =
            logical_plan_from_bytes_with_extension_codec(&bytes, &ctx.task_ctx(), &codec)?;

        assert_eq!(
            plan, &new_plan,
            "Logical plan should survive round-trip through SO codec"
        );

        Ok(())
    }

    // =========================================================================
    // 6. WASM Version: Physical Plan Round-Trip Tests
    // =========================================================================

    #[tokio::test]
    async fn wasm_should_round_trip_physical_plan() -> datafusion::error::Result<()> {
        let ctx = context();
        let codec = ExtendedBallistaPhysicalCodec::default();

        let df = ctx
            .sql("select unnest([1, 2, 3, 4, 5]) as a")
            .await?;
        let result = df.map_partitions("wasm_phys_test", dummy_func_binary(), "wasm")?;

        let plan = result.create_physical_plan().await?;
        let bytes = physical_plan_to_bytes_with_extension_codec(plan.clone(), &codec)?;
        let new_plan =
            physical_plan_from_bytes_with_extension_codec(&bytes, &ctx.task_ctx(), &codec)?;

        let plan_formatted = format!("{}", displayable(plan.as_ref()).indent(false));
        let new_plan_formatted = format!("{}", displayable(new_plan.as_ref()).indent(false));

        assert_eq!(
            plan_formatted, new_plan_formatted,
            "WASM physical plans should match after round-trip"
        );

        Ok(())
    }

    // =========================================================================
    // 7. SO Version: Physical Plan Round-Trip Tests
    // =========================================================================

    #[tokio::test]
    async fn so_should_round_trip_physical_plan() -> datafusion::error::Result<()> {
        let ctx = context();
        let codec = ExtendedBallistaPhysicalCodec::default();

        let df = ctx
            .sql("select unnest([1, 2, 3, 4, 5]) as a")
            .await?;
        let result = df.map_partitions("so_phys_test", dummy_func_binary(), "so")?;

        let plan = result.create_physical_plan().await?;
        let bytes = physical_plan_to_bytes_with_extension_codec(plan.clone(), &codec)?;
        let new_plan =
            physical_plan_from_bytes_with_extension_codec(&bytes, &ctx.task_ctx(), &codec)?;

        let plan_formatted = format!("{}", displayable(plan.as_ref()).indent(false));
        let new_plan_formatted = format!("{}", displayable(new_plan.as_ref()).indent(false));

        assert_eq!(
            plan_formatted, new_plan_formatted,
            "SO physical plans should match after round-trip"
        );

        Ok(())
    }

    // =========================================================================
    // 8. Coexistence Test: sample + mapPartitions work together
    // =========================================================================

    #[tokio::test]
    async fn should_coexist_with_sample_operator() -> datafusion::error::Result<()> {
        let ctx = context();

        // Both operators should be available on DataFrame
        let df = ctx
            .sql("select unnest(range(20)) as n")
            .await?;

        // sample works
        let sampled = df.sample(0.5, Some(42))?;
        let _ = sampled.collect().await?;

        // mapPartitions works (WASM)
        let df2 = ctx.sql("select unnest([1, 2, 3]) as n").await?;
        let mapped = df2.map_partitions("coexist_test", dummy_func_binary(), "wasm")?;
        let _ = mapped.collect().await?;

        // mapPartitions works (SO)
        let df3 = ctx.sql("select unnest([1, 2, 3]) as n").await?;
        let mapped2 = df3.map_partitions("coexist_test_so", dummy_func_binary(), "so")?;
        let _ = mapped2.collect().await?;

        Ok(())
    }
}
