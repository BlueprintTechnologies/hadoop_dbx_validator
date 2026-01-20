"""
Validation Report Display Module
==================================
Formats and displays validation results in table format.

Usage:
    from validation_report import display_validation_report

    display_validation_report(validation_result)
"""

import pandas as pd


def display_validation_report(validation_result: dict):
    """
    Display comprehensive validation report with tables.

    Args:
        validation_result: Dictionary returned from validator.validate_single_table()
    """
    # Configure pandas display options for better table formatting
    pd.set_option('display.max_colwidth', None)  # Show full column content
    pd.set_option('display.width', None)  # Auto-detect width
    pd.set_option('display.max_columns', None)  # Show all columns
    pd.set_option('display.expand_frame_repr', False)  # Don't wrap to multiple lines

    _display_summary(validation_result)
    _display_summary_table(validation_result['validations'])

    # Collation check (always runs)
    if 'collation' in validation_result['validations']:
        _display_collation_check(validation_result['validations']['collation'])

    _display_schema_validation(validation_result['validations']['schema'])
    _display_row_count_validation(validation_result['validations']['row_count'])

    # Row reconciliation (when tolerance > 0 and differences found)
    if 'reconciliation' in validation_result['validations'] and validation_result['validations']['reconciliation']:
        _display_reconciliation(validation_result['validations']['reconciliation'])

    # Case variation check (STANDARD level only)
    if 'case_variations' in validation_result['validations'] and not validation_result['validations']['case_variations'].get('skipped', False):
        _display_case_variations(validation_result['validations']['case_variations'])

    # Whitespace issues check (STANDARD level only)
    if 'whitespace_issues' in validation_result['validations'] and not validation_result['validations']['whitespace_issues'].get('skipped', False):
        _display_whitespace_issues(validation_result['validations']['whitespace_issues'])

    # Empty strings check (STANDARD level only)
    if 'empty_strings' in validation_result['validations'] and not validation_result['validations']['empty_strings'].get('skipped', False):
        _display_empty_strings(validation_result['validations']['empty_strings'])

    if 'statistics' in validation_result['validations'] and not validation_result['validations']['statistics'].get('skipped', False):
        _display_statistics_validation(validation_result['validations']['statistics'])

    if 'null_analysis' in validation_result['validations'] and not validation_result['validations']['null_analysis'].get('skipped', False):
        _display_null_analysis(validation_result['validations']['null_analysis'])

    if 'partitions' in validation_result['validations'] and not validation_result['validations']['partitions'].get('skipped', False):
        _display_partition_validation(validation_result['validations']['partitions'])

    if 'data_sampling' in validation_result['validations'] and not validation_result['validations']['data_sampling'].get('skipped', False):
        _display_data_sampling(validation_result['validations']['data_sampling'])

    if validation_result.get('recommendations'):
        _display_recommendations(validation_result['recommendations'])


def _display_summary(validation_result):
    """Display validation summary header"""
    print(f"\n📊 Validation Summary")
    print(f"Table: {validation_result['table_name']}")
    print(f"Status: {validation_result['overall_status']}")

    checks_skipped = validation_result.get('checks_skipped', 0)
    total_checks = validation_result['checks_passed'] + validation_result['checks_failed'] + checks_skipped

    if checks_skipped > 0:
        print(f"Checks: {validation_result['checks_passed']}/{total_checks} passed ({checks_skipped} skipped)")
    else:
        print(f"Checks: {validation_result['checks_passed']}/{total_checks} passed")

    print(f"Validation Level: {validation_result['validation_level']}")

    # Show auto_cast_types setting if present
    if 'auto_cast_types' in validation_result:
        auto_cast = validation_result['auto_cast_types']
        auto_cast_str = "Enabled (cast compatible types)" if auto_cast else "Disabled (strict mode - exact matches only)"
        print(f"Auto-Cast Types: {auto_cast_str}")


def _display_summary_table(validations):
    """Display summary table of all checks"""
    print("\n" + "="*70)
    print("VALIDATION RESULTS SUMMARY")
    print("="*70)

    summary_data = []
    for check_name, check_result in validations.items():
        # Handle skipped validations
        if check_result.get('skipped', False):
            status = '⏩ SKIPPED'
        # Handle warnings (passed but with warning flag)
        elif check_result.get('warning', False):
            status = '⚠️  WARNING'
        elif check_result['passed']:
            status = '✅ PASSED'
        else:
            status = '❌ FAILED'

        summary_data.append({
            'Check': check_name.replace('_', ' ').title(),
            'Status': status,
            'Message': check_result.get('message', '')
        })

    summary_df = pd.DataFrame(summary_data)
    print(summary_df.to_string(index=False))


def _display_schema_validation(schema_result):
    """Display schema validation details with type compatibility (Phase 2)"""
    print("\n" + "="*70)
    print("SCHEMA VALIDATION DETAILS")
    print("="*70)
    print(f"Total Columns - Hadoop: {schema_result['hadoop_column_count']}, Databricks: {schema_result['databricks_column_count']}")
    print(f"Columns in both: {schema_result['columns_matched']}")

    # Show type compatibility breakdown (Phase 2)
    if 'exact_matches' in schema_result:
        print(f"  - Exact type matches: {schema_result['exact_matches']}")
        print(f"  - Compatible types: {len(schema_result.get('compatible_types', []))}")
        print(f"  - Incompatible types: {len(schema_result.get('incompatible_types', []))}")

    # Show compatible types (as information, not error)
    if schema_result.get('compatible_types'):
        print(f"\n⚠️  Compatible Types ({len(schema_result['compatible_types'])} columns):")
        print(f"   These columns have different but compatible types and will be normalized for comparison:")
        compat_df = pd.DataFrame(schema_result['compatible_types'])
        compat_df.columns = ['Column', 'Hadoop Type', 'Databricks Type', 'Compatibility']
        print(compat_df.to_string(index=False))

    # Show incompatible types (actual errors)
    if schema_result.get('incompatible_types'):
        print(f"\n❌ Incompatible Types ({len(schema_result['incompatible_types'])} columns):")
        print(f"   These columns have incompatible types and cannot be safely compared:")
        incompat_df = pd.DataFrame(schema_result['incompatible_types'])
        incompat_df.columns = ['Column', 'Hadoop Type', 'Databricks Type', 'Reason']
        print(incompat_df.to_string(index=False))

    # Backward compatibility: show old-style type mismatches if no Phase 2 data
    elif schema_result.get('type_mismatches'):
        print(f"\n⚠️  Type Mismatches ({len(schema_result['type_mismatches'])} columns):")
        mismatch_df = pd.DataFrame(schema_result['type_mismatches'])
        mismatch_df.columns = ['Column', 'Hadoop Type', 'Databricks Type']
        print(mismatch_df.to_string(index=False))

    if schema_result.get('missing_in_databricks'):
        print(f"\n❌ Missing in Databricks ({len(schema_result['missing_in_databricks'])} columns):")
        print(f"   These columns exist in Hadoop but are missing in Databricks:")
        # Check if new format (list of dicts) or old format (list of strings)
        if schema_result['missing_in_databricks'] and isinstance(schema_result['missing_in_databricks'][0], dict):
            missing_df = pd.DataFrame(schema_result['missing_in_databricks'])
            missing_df.columns = ['Column', 'Hadoop Type']
        else:
            # Backward compatibility: old format (list of column names)
            missing_df = pd.DataFrame({'Column': schema_result['missing_in_databricks']})
        print(missing_df.to_string(index=False))

    if schema_result.get('extra_in_databricks'):
        print(f"\n⚠️  Extra in Databricks ({len(schema_result['extra_in_databricks'])} columns):")
        print(f"   These columns exist in Databricks but not in Hadoop (informational only, does not cause failure):")
        # Check if new format (list of dicts) or old format (list of strings)
        if schema_result['extra_in_databricks'] and isinstance(schema_result['extra_in_databricks'][0], dict):
            extra_df = pd.DataFrame(schema_result['extra_in_databricks'])
            extra_df.columns = ['Column', 'Databricks Type']
        else:
            # Backward compatibility: old format (list of column names)
            extra_df = pd.DataFrame({'Column': schema_result['extra_in_databricks']})
        print(extra_df.to_string(index=False))

    if schema_result['passed']:
        print(f"\n✅ Schema validation PASSED!")
        if schema_result.get('compatible_types'):
            print(f"   All {schema_result['columns_matched']} Hadoop columns found in Databricks (exact matches or compatible types)")
        else:
            print(f"   All {schema_result['columns_matched']} Hadoop columns match perfectly in Databricks!")

        # Mention extra columns if present (informational)
        if schema_result.get('extra_in_databricks'):
            print(f"   Note: Databricks has {len(schema_result['extra_in_databricks'])} additional columns (see above)")


def _display_row_count_validation(count_result):
    """Display row count validation"""
    print("\n" + "="*70)
    print("ROW COUNT VALIDATION")
    print("="*70)

    count_df = pd.DataFrame([{
        'Source': 'Hadoop',
        'Row Count': f"{count_result['hadoop_count']:,}",
        'Difference': f"{count_result['difference']:,}",
        'Diff %': f"{count_result['percentage_diff']:.4f}%"
    }, {
        'Source': 'Databricks',
        'Row Count': f"{count_result['databricks_count']:,}",
        'Difference': '-',
        'Diff %': '-'
    }])
    print(count_df.to_string(index=False))


def _display_reconciliation(reconciliation_result):
    """Display row reconciliation results"""
    if not reconciliation_result or not reconciliation_result.get("reconciled", False):
        return

    print("\n" + "="*70)
    print("ROW RECONCILIATION")
    print("="*70)

    missing = reconciliation_result.get("missing_count", 0)
    extra = reconciliation_result.get("extra_count", 0)
    common = reconciliation_result.get("common_count", 0)
    csv_path = reconciliation_result.get("csv_path", "")

    # Create reconciliation table
    reconcile_df = pd.DataFrame([{
        'Category': 'Missing in Databricks',
        'Count': f"{missing:,}",
        'Description': 'Rows in Hadoop not found in Databricks'
    }, {
        'Category': 'Extra in Databricks',
        'Count': f"{extra:,}",
        'Description': 'Rows in Databricks not found in Hadoop'
    }, {
        'Category': 'Common Rows',
        'Count': f"{common:,}",
        'Description': 'Rows matching in both tables'
    }])

    print(reconcile_df.to_string(index=False))

    if csv_path:
        print(f"\nℹ️  Differing rows saved to: {csv_path}")
        print(f"   (CSV file contains both missing and extra rows with 'source' column)")

    if missing > 0 or extra > 0:
        print(f"\n⚠️  Row differences detected:")
        if missing > 0:
            print(f"   • {missing:,} rows exist in Hadoop but not in Databricks")
        if extra > 0:
            print(f"   • {extra:,} rows exist in Databricks but not in Hadoop")
        print(f"\n✓ Remaining validations run on common subset ({common:,} rows)")
    else:
        print(f"\n✅ All rows match perfectly (no differences found)")


def _display_statistics_validation(stats_result):
    """Display statistics validation table with type compatibility (Phase 2)"""
    print("\n" + "="*70)
    print("STATISTICS VALIDATION")
    print("="*70)
    print(f"Status: {'✅ PASSED' if stats_result['passed'] else '❌ FAILED'}")

    # Show skipped columns due to type incompatibility (Phase 2)
    skipped_cols = stats_result.get('skipped_columns', [])
    if skipped_cols:
        print(f"\n⚠️  Skipped Columns ({len(skipped_cols)} columns due to type incompatibility):")
        skip_data = []
        for col, h_type, d_type, reason in skipped_cols:
            skip_data.append({
                'Column': col,
                'Hadoop Type': h_type,
                'Databricks Type': d_type if d_type else 'Missing',
                'Reason': reason
            })
        skip_df = pd.DataFrame(skip_data)
        print(skip_df.to_string(index=False))

    comparisons = stats_result.get('comparisons', [])
    if not comparisons:
        print("   No numeric columns found in table")
        return

    stats_data = []
    for comp in comparisons:
        # Show type if it differs between Hadoop and Databricks
        col_display = comp['column']
        if comp.get('hadoop_type') and comp.get('databricks_type'):
            if comp['hadoop_type'] != comp['databricks_type']:
                col_display = f"{comp['column']} ({comp['hadoop_type']}→{comp['databricks_type']})"

        stats_data.append({
            'Column': col_display,
            'Match': '✅' if comp['matched'] else '❌',
            'H_Min': comp['hadoop_stats'].get('min'),
            'H_Max': comp['hadoop_stats'].get('max'),
            'H_Mean': f"{comp['hadoop_stats'].get('mean'):.2f}" if comp['hadoop_stats'].get('mean') else None,
            'D_Min': comp['databricks_stats'].get('min'),
            'D_Max': comp['databricks_stats'].get('max'),
            'D_Mean': f"{comp['databricks_stats'].get('mean'):.2f}" if comp['databricks_stats'].get('mean') else None,
        })

    stats_df = pd.DataFrame(stats_data)
    print(stats_df.to_string(index=False))


def _display_null_analysis(null_result):
    """Display null analysis table"""
    print("\n" + "="*70)
    print("NULL ANALYSIS")
    print("="*70)
    print(f"Status: {'✅ PASSED' if null_result['passed'] else '❌ FAILED'}")

    comparisons = null_result.get('comparisons', [])
    null_data = []
    for comp in comparisons:
        null_data.append({
            'Column': comp['column'],
            'Match': '✅' if comp['matched'] else '❌',
            'Hadoop Nulls': comp['hadoop_nulls'],
            'Databricks Nulls': comp['databricks_nulls'],
            'Difference': comp['difference']
        })

    null_df = pd.DataFrame(null_data)
    print(null_df.to_string(index=False))


def _display_partition_validation(partition_result):
    """Display partition validation"""
    print("\n" + "="*70)
    print("PARTITION VALIDATION")
    print("="*70)

    if not partition_result.get('is_partitioned'):
        print(f"Status: ✅ Table not partitioned")
        return

    partition_summary = pd.DataFrame([{
        'Metric': 'Hadoop Partitions',
        'Value': f"{partition_result['hadoop_partition_count']:,}"
    }, {
        'Metric': 'Databricks Partitions',
        'Value': f"{partition_result['databricks_partition_count']:,}"
    }, {
        'Metric': 'Missing in Databricks',
        'Value': f"{partition_result['missing_count']:,}"
    }, {
        'Metric': 'Extra in Databricks',
        'Value': f"{partition_result['extra_count']:,}"
    }])
    print(partition_summary.to_string(index=False))

    if partition_result['missing_count'] > 0:
        print(f"\n⚠️  Missing Partitions:")
        missing_parts_df = pd.DataFrame(partition_result['missing_in_databricks'][:20])
        print(missing_parts_df.to_string(index=False))


def _display_data_sampling(sampling_result):
    """Display data sampling results"""
    print("\n" + "="*70)
    print("DATA SAMPLING")
    print("="*70)

    # Calculate actual rows not found (sample_size - matched_rows)
    sample_size = sampling_result.get('sample_size', 0)
    matched_rows = sampling_result.get('matched_rows', 0)
    actual_not_found = sample_size - matched_rows

    sampling_summary = pd.DataFrame([{
        'Metric': 'Status',
        'Value': '✅ PASSED' if sampling_result['passed'] else '❌ FAILED'
    }, {
        'Metric': 'Sample Size',
        'Value': sample_size
    }, {
        'Metric': 'Rows Found',
        'Value': matched_rows
    }, {
        'Metric': 'Rows Not Found',
        'Value': actual_not_found
    }, {
        'Metric': 'Match Rate',
        'Value': f"{sampling_result.get('match_rate', 0):.1f}%"
    }, {
        'Metric': 'Columns Checked',
        'Value': sampling_result.get('columns_checked', 0)
    }, {
        'Metric': 'Columns Skipped',
        'Value': sampling_result.get('columns_skipped', 0)
    }])
    print(sampling_summary.to_string(index=False))

    # Show incompatible columns if any
    incompatible_cols = sampling_result.get('incompatible_columns', [])
    if incompatible_cols:
        print(f"\n⚠️  Incompatible Columns (skipped from sampling):")
        incompat_data = []
        for col, h_type, d_type, reason in incompatible_cols:
            incompat_data.append({
                'Column': col,
                'Hadoop Type': h_type,
                'Databricks Type': d_type,
                'Reason': reason
            })
        incompat_df = pd.DataFrame(incompat_data)
        print(incompat_df.to_string(index=False))

    # Show rows not found in Databricks
    not_found_rows = sampling_result.get('not_found_rows', [])

    # If we have unmatched rows but the list is empty, show a warning
    if actual_not_found > 0 and not not_found_rows:
        print(f"\n⚠️  WARNING: {actual_not_found} rows were not found in Databricks")
        print(f"   However, detailed row information could not be collected (likely due to collection error)")
        print(f"   This indicates a data mismatch issue that needs investigation")

    if not_found_rows:
        print(f"\n❌ Rows NOT FOUND in Databricks (showing {len(not_found_rows)} rows out of {actual_not_found} total):")
        print(f"   These rows exist in Hadoop but could not be found in Databricks\n")

        # Collect all rows into a single DataFrame for easier comparison
        not_found_data = []
        for not_found in not_found_rows:
            row_dict = {'Row#': not_found['row_num']}
            row_dict.update(not_found['hadoop_row'])
            not_found_data.append(row_dict)

        not_found_df = pd.DataFrame(not_found_data)

        # If too many columns, show in chunks or transpose
        if len(not_found_df.columns) > 10:
            print(f"   ⚠️  Table has {len(not_found_df.columns)-1} columns. Showing first 10 columns:")
            print(not_found_df.iloc[:, :11].to_string(index=False))  # Row# + first 10 data columns
            print(f"\n   To see all columns, access the full validation result dictionary")
        else:
            print(not_found_df.to_string(index=False))

    # Don't show sample preview when match rate is 100% - no need to display
    # When match rate < 100%, the not_found_rows section above already shows problematic rows


def _display_collation_check(collation_result):
    """Display collation check results"""
    print("\n" + "="*70)
    print("COLLATION CHECK")
    print("="*70)

    status = "✅ PASSED" if collation_result['passed'] else "⚠️  WARNING"
    print(f"Status: {status}")
    print(f"String columns checked: {collation_result['string_columns_checked']}")
    print(f"Message: {collation_result['message']}")

    if collation_result.get('non_binary_collations'):
        print("\n⚠️  Columns with non-binary (case-insensitive) collation:")
        collation_df = pd.DataFrame(collation_result['non_binary_collations'])
        print(collation_df.to_string(index=False))

        print("\n⚠️  Risk: Case-insensitive collation may cause:")
        print("   - Row count mismatches (duplicate keys treated as identical)")
        print("   - Duplicate key violations during MERGE operations")
        print("   - JOIN result differences (more rows matched)")
        print("   - Partition key mismatches")
        print("\n💡 Recommendation: Use UTF8_BINARY collation to match Hadoop's behavior")
        print("   ALTER TABLE <table> ALTER COLUMN <column> SET COLLATION UTF8_BINARY;")


def _display_case_variations(case_var_result):
    """Display case variation check results"""
    print("\n" + "="*70)
    print("CASE VARIATION CHECK")
    print("="*70)

    status = "✅ PASSED" if case_var_result['passed'] else "⚠️  WARNING"
    print(f"Status: {status}")
    print(f"String columns checked: {case_var_result['columns_checked']}")
    print(f"Message: {case_var_result['message']}")

    has_case_insensitive_collation = case_var_result.get('has_case_insensitive_collation', False)
    has_variations = len(case_var_result.get('columns_with_variations', [])) > 0
    partition_cols_with_variations = case_var_result.get('partition_columns_with_variations', [])

    if case_var_result.get('columns_with_variations'):
        print("\n📊 Columns with case variations in data:\n")

        for col_info in case_var_result['columns_with_variations']:
            is_partition = col_info.get('is_partition_column', False)
            marker = "⚠️  PARTITION COLUMN" if is_partition else "📌"

            print(f"{marker} {col_info['column']}:")
            print(f"   Source: {col_info['source'].upper()}")
            print(f"   Distinct values: {col_info['distinct_values']}")
            print(f"   Distinct lowercase: {col_info['distinct_lowercase']}")
            print(f"   Case variations: {col_info['case_variations']}")

            if col_info.get('examples'):
                print(f"   Examples of variations:")
                for example_set in col_info['examples']:
                    print(f"     • {', '.join([f'\"{v}\"' for v in example_set])}")
            print()

        # Notice if partition columns have case variations
        if partition_cols_with_variations:
            print("⚠️  DATA QUALITY NOTICE: Partition columns with case variations")
            print("   Affected partition columns:")
            for col_info in partition_cols_with_variations:
                print(f"     - {col_info['column']}")
            print("\n   What this means:")
            print("   - This structure ALREADY EXISTS in Hadoop")
            print("   - Migration will PRESERVE this structure (e.g., fab=TX/ and fab=tx/ as separate partitions)")
            print("   - This is NOT a migration failure - structure is correctly preserved")
            print("\n   Potential Impact:")
            print("   - Queries like WHERE fab='TX' will only read fab=TX partition (misses fab=tx)")
            print("   - Users need to be aware of all partition value variations")
            print("\n💡 Recommendation:")
            print("   Option 1: Accept existing structure (queries must account for all variations)")
            print("   Option 2: Normalize in Hadoop if consolidation desired (UPPER/LOWER all values)")

        # Show warning only if BOTH conditions are true (for non-partition columns)
        if has_case_insensitive_collation and has_variations:
            print("⚠️  PROBLEM: Case-insensitive collation + case variations!")
            print("   Risk:")
            print("   - These values will be treated as duplicates")
            print("   - May cause MERGE failures or unexpected data loss")
            print("   - JOIN operations will return more matches than expected")
            print("\n💡 Recommendations:")
            print("   Option 1: Normalize case in Hadoop before migration (make all lowercase/uppercase)")
            print("   Option 2: Change Databricks collation to UTF8_BINARY (case-sensitive like Hadoop)")
        elif has_variations and not has_case_insensitive_collation:
            if not partition_cols_with_variations:
                print("✅ No problem: Case variations exist but collation is case-sensitive")
                print("   These values are treated as distinct (matching Hadoop behavior)")


def _display_whitespace_issues(whitespace_result):
    """Display whitespace and control character issues"""
    print("\n" + "="*70)
    print("WHITESPACE & CONTROL CHARACTER CHECK")
    print("="*70)

    status = "✅ PASSED" if whitespace_result['passed'] else "⚠️  WARNING"
    print(f"Status: {status}")
    print(f"String columns checked: {whitespace_result['columns_checked']}")
    print(f"Columns with issues: {len(whitespace_result.get('columns_with_issues', []))}")
    print(f"Message: {whitespace_result['message']}")

    columns_with_issues = whitespace_result.get('columns_with_issues', [])
    if columns_with_issues:
        print("\n📊 Columns with whitespace/control character issues:\n")

        for col_info in columns_with_issues:
            print(f"📌 {col_info['column']}:")

            for issue in col_info['issues']:
                print(f"   • {issue}")

            if col_info.get('examples'):
                print(f"   Examples (showing value representations):")
                for example in col_info['examples']:
                    print(f"     • {example}")
            print()

        print("⚠️  Impact:")
        print("   - String comparisons may fail unexpectedly")
        print("   - JOINs might miss matches due to invisible characters")
        print("   - Data quality issues from source system")
        print("\n💡 Recommendation:")
        print("   Clean data in Hadoop before migration using TRIM() and regexp_replace()")


def _display_empty_strings(empty_string_result):
    """Display empty string vs NULL check results"""
    print("\n" + "="*70)
    print("EMPTY STRING vs NULL CHECK")
    print("="*70)

    status = "✅ PASSED" if empty_string_result['passed'] else "⚠️  WARNING"
    print(f"Status: {status}")
    print(f"String columns checked: {empty_string_result['columns_checked']}")
    print(f"Columns with empty strings: {len(empty_string_result.get('columns_with_empty_strings', []))}")
    print(f"Message: {empty_string_result['message']}")

    columns_with_empty_strings = empty_string_result.get('columns_with_empty_strings', [])
    if columns_with_empty_strings:
        print("\n📊 Columns with empty strings:\n")

        empty_string_data = []
        for col_info in columns_with_empty_strings:
            empty_string_data.append({
                'Column': col_info['column'],
                'Empty Strings': f"{col_info['empty_string_count']:,}",
                'NULLs': f"{col_info['null_count']:,}",
                'Total Nullish': f"{col_info['total_nullish']:,}",
                'Percentage': f"{col_info['percentage']:.2f}%"
            })

        empty_df = pd.DataFrame(empty_string_data)
        print(empty_df.to_string(index=False))

        print("\n⚠️  Impact:")
        print("   - Hive sometimes blurs empty string and NULL")
        print("   - Spark keeps them distinct, affecting COUNT/JOIN/filter behavior")
        print("   - Empty strings are included in COUNT(*), NULLs are not")
        print("   - May cause row count differences in aggregations")
        print("\n💡 Recommendation:")
        print("   Decide on consistent NULL handling strategy:")
        print("   Option 1: Convert empty strings to NULL (NULLIF(col, ''))")
        print("   Option 2: Keep empty strings but document behavior difference")


def _display_recommendations(recommendations):
    """Display recommendations table"""
    if not recommendations:  # Don't display if empty
        return

    print("\n" + "="*70)
    print("RECOMMENDATIONS")
    print("="*70)
    rec_df = pd.DataFrame({
        '#': range(1, len(recommendations) + 1),
        'Recommendation': recommendations
    })
    print(rec_df.to_string(index=False))
