"""
Hadoop to Databricks Table Validation Module
=============================================
Validates migrated tables between Hadoop HDFS and Databricks Unity Catalog.

Usage:
    from hadoop_validator import HadoopDatabricksValidator

    validator = HadoopDatabricksValidator(spark, hadoop_fs, active_namenode)
    result = validator.validate_single_table(
        hadoop_path="/user/hive/warehouse/db/table",
        databricks_table="catalog.schema.table",
        validation_level="STANDARD"
    )
"""

import random
import re
import time
from datetime import datetime
from functools import reduce
from operator import and_, or_
from typing import Any, Dict, List, Optional, Tuple

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    IntegerType, LongType, DoubleType, FloatType,
    DecimalType, ShortType, ByteType
)


class HadoopDatabricksValidator:
    """Single table validation between Hadoop and Databricks"""

    def __init__(self, spark: SparkSession, hadoop_fs, active_namenode: str):
        """
        Initialize validator.

        Args:
            spark: SparkSession object
            hadoop_fs: Hadoop FileSystem object (from hadoop_connection.get_hdfs_filesystem)
            active_namenode: Active namenode host:port
        """
        self.spark = spark
        self.hadoop_fs = hadoop_fs
        self.active_namenode = active_namenode

    def discover_partitions(self, databricks_table: str, limit: int = 20) -> List[Dict]:
        """
        Discover available partitions in a Databricks table.

        Args:
            databricks_table: Databricks table name (e.g., "catalog.schema.table")
            limit: Maximum number of partitions to return (default 20)

        Returns:
            List of partition dictionaries

        Example:
            partitions = validator.discover_partitions("mfg.measurement.tx_pcm_par")
            # Returns: [
            #   {"fab": "SMSNGS1", "year": 2022, "month": 1, "day": 1},
            #   {"fab": "ICN8", "year": 2025, "month": 2, "day": 14},
            #   ...
            # ]
        """
        print(f"\n🔍 Discovering partitions in {databricks_table}...")

        # Get partition columns from table description
        describe_df = self.spark.sql(f"DESCRIBE EXTENDED {databricks_table}")
        partition_section = False
        partition_cols = []

        for row in describe_df.collect():
            col_name = row[0] if row[0] else ""
            if "# Partition Information" in col_name:
                partition_section = True
                continue
            if partition_section and col_name.startswith("# "):
                break
            if partition_section and col_name and not col_name.startswith("#"):
                partition_cols.append(col_name)

        if not partition_cols:
            print("   ⚠️  No partitions found in table")
            return []

        print(f"   Partition columns: {partition_cols}")

        # Get distinct partition values
        partition_values = (
            self.spark.table(databricks_table)
            .select(partition_cols)
            .distinct()
            .limit(limit)
            .collect()
        )

        # Convert to list of dicts
        partitions = []
        for row in partition_values:
            partition_dict = {col: row[col] for col in partition_cols}
            partitions.append(partition_dict)

        print(f"   Found {len(partitions)} partitions (showing up to {limit})")
        for i, part in enumerate(partitions[:5], 1):
            print(f"   {i}. {part}")
        if len(partitions) > 5:
            print(f"   ... and {len(partitions) - 5} more")

        return partitions

    def discover_hadoop_partitions(self, hadoop_path: str, limit: int = 20) -> List[Dict]:
        """
        Discover available partitions in a Hadoop HDFS directory.

        Args:
            hadoop_path: HDFS path (e.g., "/user/hive/warehouse/db/table")
            limit: Maximum number of partitions to return (default 20)

        Returns:
            List of partition dictionaries

        Example:
            partitions = validator.discover_hadoop_partitions(
                "/user/hive/warehouse/mfg_measurement.db/tx_pcm_par"
            )
            # Returns: [
            #   {"fab": "SMSNGS1", "year": 2022, "month": 1, "day": 1},
            #   {"fab": "ICN8", "year": 2025, "month": 2, "day": 14},
            #   ...
            # ]
        """
        print(f"\n🔍 Discovering partitions in Hadoop HDFS: {hadoop_path}...")

        Path = self.spark._jvm.org.apache.hadoop.fs.Path

        # List the base directory
        base_path = Path(hadoop_path)

        if not self.hadoop_fs.exists(base_path):
            print(f"   ❌ Path does not exist: {hadoop_path}")
            return []

        # Recursively discover all partition combinations
        all_partitions = []
        self._discover_partitions_recursive(hadoop_path, {}, all_partitions, limit)

        if not all_partitions:
            print("   ⚠️  No partitions found (table may not be partitioned)")
            return []

        print(f"   Found {len(all_partitions)} partition combinations (showing up to {limit})")
        for i, part in enumerate(all_partitions[:5], 1):
            print(f"   {i}. {part}")
        if len(all_partitions) > 5:
            print(f"   ... and {len(all_partitions) - 5} more")

        return all_partitions[:limit]

    def _discover_partitions_recursive(
        self, current_path: str, current_partition: Dict, result: List[Dict], limit: int
    ):
        """
        Recursively discover partition directories.

        Partitions are stored as nested directories like:
        /table/fab=SMSNGS1/year=2022/month=1/day=1/
        """
        if len(result) >= limit:
            return  # Stop if we've found enough

        Path = self.spark._jvm.org.apache.hadoop.fs.Path

        # List directories in current path
        statuses = self.hadoop_fs.listStatus(Path(current_path))

        has_partitions = False
        has_data_files = False

        for status in statuses:
            path_str = status.getPath().toString()
            name = status.getPath().getName()

            if status.isDirectory():
                # Check if this is a partition directory (format: key=value)
                if "=" in name:
                    has_partitions = True
                    parts = name.split("=", 1)
                    if len(parts) == 2:
                        key, value = parts
                        # Try to convert to int if possible
                        try:
                            value = int(value)
                        except ValueError:
                            pass  # Keep as string

                        # Add this partition key to current partition
                        new_partition = current_partition.copy()
                        new_partition[key] = value

                        # Recurse into this directory
                        self._discover_partitions_recursive(
                            path_str, new_partition, result, limit
                        )
            else:
                # Found a data file (not a partition directory)
                has_data_files = True

        # If we found data files and no more partition directories,
        # this is a leaf partition - add it to results
        if has_data_files and not has_partitions and current_partition:
            if current_partition not in result:
                result.append(current_partition.copy())

    def _build_partition_filters(self, partition: Dict) -> Tuple[str, str]:
        """
        Build both Hadoop and Databricks partition filters from a partition dictionary.

        Args:
            partition: Dictionary like {"fab": "SMSNGS1", "year": 2022, "month": 1}

        Returns:
            Tuple of (hadoop_filter, databricks_filter)
            Example: ("fab=SMSNGS1/year=2022/month=1", "fab='SMSNGS1' AND year=2022 AND month=1")
        """
        # Build Hadoop path filter (directory format)
        hadoop_parts = []
        for key, value in partition.items():
            hadoop_parts.append(f"{key}={value}")
        hadoop_filter = "/".join(hadoop_parts)

        # Build Databricks SQL filter (WHERE clause format)
        databricks_parts = []
        for key, value in partition.items():
            if isinstance(value, str):
                databricks_parts.append(f"{key}='{value}'")
            else:
                databricks_parts.append(f"{key}={value}")
        databricks_filter = " AND ".join(databricks_parts)

        return hadoop_filter, databricks_filter

    def parse_partition_filter(self, filter_value):
        """
        Parse YAML filter notation to Python objects.

        Supports:
        - Range: "1-12" → range(1, 13)
        - Comparison: "<= 2021", ">= 2022", "< 2020", "> 2023"
        - List: ["US", "EU"] → ["US", "EU"]
        - Exact: "SMSNGS1" → "SMSNGS1"

        Args:
            filter_value: String or list from YAML

        Returns:
            Python object (range, lambda, list, or value)
        """
        # List values (already parsed by YAML)
        if isinstance(filter_value, list):
            return filter_value

        # String values need parsing
        if isinstance(filter_value, str):
            # Range notation: "1-12"
            if "-" in filter_value and filter_value.replace("-", "").replace(" ", "").isdigit():
                parts = filter_value.split("-")
                start = int(parts[0].strip())
                end = int(parts[1].strip())
                return range(start, end + 1)

            # Comparison operators
            if filter_value.startswith("<="):
                value = int(filter_value[2:].strip())
                return lambda x: x <= value

            if filter_value.startswith(">="):
                value = int(filter_value[2:].strip())
                return lambda x: x >= value

            if filter_value.startswith("<"):
                value = int(filter_value[1:].strip())
                return lambda x: x < value

            if filter_value.startswith(">"):
                value = int(filter_value[1:].strip())
                return lambda x: x > value

        # Exact match (string, int, etc.)
        return filter_value

    def filter_partitions(self, partitions: List[Dict], criteria: Dict) -> List[Dict]:
        """
        Filter partitions based on flexible criteria.

        Supports:
        - Exact match: {"fab": "SMSNGS1"}
        - List of values: {"month": [1, 2, 3]}
        - Range: {"day": range(1, 13)}
        - Lambda function: {"year": lambda y: y < 2022}
        - Comparison: {"day": lambda d: d <= 12}

        Args:
            partitions: List of partition dicts from discover_hadoop_partitions()
            criteria: Dict mapping partition column to filter criteria

        Returns:
            Filtered list of partitions

        Example:
            # Get all partitions
            all_parts = validator.discover_hadoop_partitions(hadoop_path, limit=1000)

            # Filter to fab=SMSNGS1, year before 2022, days 1-12
            filtered = validator.filter_partitions(all_parts, {
                "fab": "SMSNGS1",
                "year": lambda y: y < 2022,
                "day": range(1, 13)
            })
        """
        filtered = []

        for partition in partitions:
            match = True

            for col, criterion in criteria.items():
                # Skip if partition doesn't have this column
                if col not in partition:
                    match = False
                    break

                value = partition[col]

                # Check different criterion types
                if callable(criterion):
                    # Lambda function: {"year": lambda y: y < 2022}
                    if not criterion(value):
                        match = False
                        break
                elif isinstance(criterion, (list, tuple)):
                    # List of values: {"month": [1, 2, 3]}
                    if value not in criterion:
                        match = False
                        break
                elif isinstance(criterion, range):
                    # Range: {"day": range(1, 13)} means 1-12 inclusive
                    if value not in criterion:
                        match = False
                        break
                else:
                    # Exact match: {"fab": "SMSNGS1"}
                    if value != criterion:
                        match = False
                        break

            if match:
                filtered.append(partition)

        return filtered

    def build_date_filter(
        self,
        year_col: str = "year",
        month_col: str = "month",
        day_col: str = "day",
        date_from: Optional[str] = None,
        date_to: Optional[str] = None
    ) -> str:
        """
        Build SQL filter for date range when partitions are split into year/month/day columns.

        Args:
            year_col: Name of year partition column (default: "year")
            month_col: Name of month partition column (default: "month")
            day_col: Name of day partition column (default: "day")
            date_from: Start date in YYYY-MM-DD format (inclusive, optional)
            date_to: End date in YYYY-MM-DD format (inclusive, optional)

        Returns:
            SQL WHERE clause string for partition filtering

        Example:
            # All data up to and including 2025-10-29
            filter_sql = validator.build_date_filter(date_to="2025-10-29")

            # All data from 2024-01-01 onwards
            filter_sql = validator.build_date_filter(date_from="2024-01-01")

            # Date range: 2024-01-01 to 2025-10-29
            filter_sql = validator.build_date_filter(date_from="2024-01-01", date_to="2025-10-29")

            # Custom column names
            filter_sql = validator.build_date_filter(
                year_col="yr", month_col="mth", day_col="dy",
                date_to="2025-10-29"
            )
        """
        if not date_from and not date_to:
            raise ValueError("Must specify at least one of date_from or date_to")

        filters = []

        if date_from:
            # Parse date_from
            from_parts = date_from.split("-")
            if len(from_parts) != 3:
                raise ValueError(f"date_from must be in YYYY-MM-DD format, got: {date_from}")
            from_year = int(from_parts[0])
            from_month = int(from_parts[1])
            from_day = int(from_parts[2])

            # Build filter: date >= from_date
            # (year > from_year) OR (year = from_year AND month > from_month) OR (year = from_year AND month = from_month AND day >= from_day)
            from_filter = (
                f"({year_col} > {from_year}) OR "
                f"({year_col} = {from_year} AND {month_col} > {from_month}) OR "
                f"({year_col} = {from_year} AND {month_col} = {from_month} AND {day_col} >= {from_day})"
            )
            filters.append(from_filter)

        if date_to:
            # Parse date_to
            to_parts = date_to.split("-")
            if len(to_parts) != 3:
                raise ValueError(f"date_to must be in YYYY-MM-DD format, got: {date_to}")
            to_year = int(to_parts[0])
            to_month = int(to_parts[1])
            to_day = int(to_parts[2])

            # Build filter: date <= to_date
            # (year < to_year) OR (year = to_year AND month < to_month) OR (year = to_year AND month = to_month AND day <= to_day)
            to_filter = (
                f"({year_col} < {to_year}) OR "
                f"({year_col} = {to_year} AND {month_col} < {to_month}) OR "
                f"({year_col} = {to_year} AND {month_col} = {to_month} AND {day_col} <= {to_day})"
            )
            filters.append(to_filter)

        # Combine filters with AND
        if len(filters) == 1:
            return filters[0]
        else:
            return f"({filters[0]}) AND ({filters[1]})"

    def validate_single_table(
        self,
        hadoop_path: str,
        databricks_table: str,
        partition: Optional[Dict] = None,
        partition_filter_sql: Optional[str] = None,
        validation_level: str = "STANDARD",
        tolerance_threshold: float = 0.0,
        stats_tolerance: float = 1e-4,
        use_temp_table: bool = True,
        data_sample_size: int = 3000,
        temp_table_prefix: str = "temp_validation",
        max_columns_to_check: int = -1,
        verbose: bool = False,
        auto_cast_types: bool = False,
        reconcile_output_dir: str = ".",
    ) -> Dict:
        """
        Validate a single table between Hadoop and Databricks.

        Args:
            hadoop_path: HDFS path (e.g., "/user/hive/warehouse/db/table")
            databricks_table: Databricks table (e.g., "catalog.schema.table")
            partition: Optional partition dict (e.g., {"fab": "SMSNGS1", "year": 2022, "month": 1})
                      If None, validates entire table. Mutually exclusive with partition_filter_sql.
            partition_filter_sql: Optional SQL WHERE clause for date range filtering
                                 (e.g., "date <= '2025-11-10'" or "year = 2024 AND month <= 6")
                                 Applied to both Hadoop and Databricks tables.
                                 Mutually exclusive with partition parameter.
            validation_level: QUICK or STANDARD
                - QUICK: Schema + Row Count only (fastest)
                - STANDARD: Full validation (statistics, null analysis, data sampling)
            tolerance_threshold: Acceptable row count difference (default 0.0 = exact match required).
                                If 0, requires exact match with no reconciliation.
                                If > 0 and row difference is within this threshold, triggers reconciliation
                                to find and exclude differing rows, then validates the common subset.
            stats_tolerance: Relative difference threshold for statistics comparison (default 1e-4 = 0.01%)
                            Use smaller value (e.g., 1e-6) for stricter comparison, larger (e.g., 1e-2) for looser
            use_temp_table: If True, writes Hadoop data to temp Delta table for efficient comparison
                           Recommended for clusters with limited memory (default: True)
            data_sample_size: Number of rows to sample for data validation check (default: 3000)
                             If table has fewer rows, all rows are validated.
                             Example: 3000 = check 3000 random rows for exact matches
            temp_table_prefix: Prefix for temp table name (default: "temp_validation")
            max_columns_to_check: Maximum columns to check for statistics and null analysis (default: -1 = all columns)
                                 Set to positive number to limit column sampling for faster validation
            verbose: If True, show detailed progress messages. If False, show only essential info (default: False)
            auto_cast_types: If False (default), ALL type mismatches are reported as incompatible
                            and only exact-match columns are compared.
                            If True, compatible types (binary→string, binary→timestamp, etc.)
                            are cast for comparison.
            reconcile_output_dir: Directory to save CSV files with differing rows (default: ".").
                                 CSV includes rows missing in Databricks and extra rows in Databricks.

        Returns:
            Dict with validation results

        Example:
            # Validate entire table (memory efficient)
            result = validator.validate_single_table(
                hadoop_path="/user/hive/warehouse/db/table",
                databricks_table="catalog.schema.table"
            )

            # Validate specific partition
            result = validator.validate_single_table(
                hadoop_path="/user/hive/warehouse/db/table",
                databricks_table="catalog.schema.table",
                partition={"fab": "SMSNGS1", "year": 2022, "month": 1, "day": 1}
            )

            # Validate all partitions up to a date (date range filtering)
            result = validator.validate_single_table(
                hadoop_path="/user/hive/warehouse/db/table",
                databricks_table="catalog.schema.table",
                partition_filter_sql="date <= '2025-11-10'"
            )

            # Check 5000 rows for exact matches (default is 3000)
            result = validator.validate_single_table(
                hadoop_path="/user/hive/warehouse/db/table",
                databricks_table="catalog.schema.table",
                data_sample_size=5000
            )
        """
        # Validate mutually exclusive parameters
        if partition and partition_filter_sql:
            raise ValueError("partition and partition_filter_sql are mutually exclusive. Use one or the other.")

        # Build partition filters if provided
        hadoop_partition_filter = None
        databricks_partition_filter = None

        if partition:
            hadoop_partition_filter, databricks_partition_filter = self._build_partition_filters(partition)
            if verbose:
                print(f"\nPartition filter: {hadoop_partition_filter}")
        elif partition_filter_sql:
            # SQL filter will be applied to DataFrame after loading
            databricks_partition_filter = partition_filter_sql
            if verbose:
                print(f"\nSQL filter: {partition_filter_sql}")

        if verbose:
            print(f"\n{'='*70}")
            print(f"VALIDATING TABLE")
            print(f"{'='*70}")
            print(f"Hadoop:     {hadoop_path}")
            print(f"Databricks: {databricks_table}")
            print(f"Level:      {validation_level}")
            print(f"Strategy:   {'Temp Delta Table' if use_temp_table else 'In-Memory'}")
            print(f"{'='*70}\n")
        else:
            filter_str = ""
            if partition:
                filter_str = f" [{partition}]"
            elif partition_filter_sql:
                filter_str = f" [WHERE {partition_filter_sql}]"
            print(f"\nValidating{filter_str}: {hadoop_path} -> {databricks_table}")

        validation_result = {
            "table_name": databricks_table,
            "hadoop_path": hadoop_path,
            "timestamp": datetime.now().isoformat(),
            "validation_level": validation_level,
            "auto_cast_types": auto_cast_types,
            "validations": {},
            "overall_status": "PENDING",
            "checks_passed": 0,
            "checks_failed": 0,
            "recommendations": [],
        }

        # Build full paths
        hadoop_full_path = f"hdfs://{self.active_namenode}{hadoop_path}"
        if hadoop_partition_filter:
            hadoop_full_path += f"/{hadoop_partition_filter}"

        temp_table_name = None

        try:
            # ===============================
            # Step 1: Load and prepare Hadoop data
            # ===============================
            if verbose:
                print("Loading Hadoop data...")
            # Use basePath to infer partition columns from directory structure (standard Hive partitioning)
            hadoop_df = self.spark.read.option("basePath", hadoop_full_path).format("parquet").load(hadoop_full_path)

            # IMPORTANT: Add partition columns back to the dataframe
            # When reading from a specific partition path, Spark doesn't include partition columns
            # They are in the directory path (fab=X/year=Y), not in the Parquet files
            if partition:
                if verbose:
                    print(f"  Adding partition columns: {list(partition.keys())}")
                for key, value in partition.items():
                    hadoop_df = hadoop_df.withColumn(key, F.lit(value))
            elif partition_filter_sql:
                # Apply SQL filter to DataFrame (reads entire table, then filters)
                if verbose:
                    print(f"  Applying filter: {partition_filter_sql}")
                hadoop_df = hadoop_df.filter(partition_filter_sql)

            # Get row count efficiently (will be reused)
            hadoop_count = hadoop_df.count()
            if not verbose:
                print(f"  Hadoop: {hadoop_count:,} rows", end="")
            else:
                print(f"  Loaded {hadoop_count:,} rows")

            # ===============================
            # Step 2: Write to temp Delta table (memory efficient)
            # ===============================
            if use_temp_table:
                # Extract catalog and schema from databricks_table to create temp table in same location
                # Example: "catalog.schema.table" -> temp table should be "catalog.schema.temp_validation_XXX"
                table_parts = databricks_table.split('.')
                if len(table_parts) >= 3:
                    # Three-part name: catalog.schema.table
                    temp_table_name = f"{table_parts[0]}.{table_parts[1]}.{temp_table_prefix}_{int(time.time())}"
                elif len(table_parts) == 2:
                    # Two-part name: schema.table (use current catalog)
                    temp_table_name = f"{table_parts[0]}.{temp_table_prefix}_{int(time.time())}"
                else:
                    # Single name: table (use current catalog and schema)
                    temp_table_name = f"{temp_table_prefix}_{int(time.time())}"

                if verbose:
                    print(f"  Writing to temp table: {temp_table_name}")
                hadoop_df.write.format("delta").mode("overwrite").saveAsTable(temp_table_name)

                # Re-load from Delta (now both sources are Delta tables)
                hadoop_df = self.spark.table(temp_table_name)
            else:
                # Cache in memory (only for small tables)
                if verbose:
                    print("  Caching in memory...")
                hadoop_df = hadoop_df.cache()
                hadoop_df.count()  # Force cache

            # ===============================
            # Step 3: Load Databricks table
            # ===============================
            databricks_df = self.spark.table(databricks_table)
            if databricks_partition_filter:
                databricks_df = databricks_df.filter(databricks_partition_filter)

            databricks_count = databricks_df.count()
            if not verbose:
                print(f" | Databricks: {databricks_count:,} rows", end="")
            else:
                print(f"  Loaded {databricks_count:,} rows from Databricks")

            # ===============================
            # Step 4: Run validations (optimized - no redundant scans)
            # ===============================

            # Validation Level 1: QUICK (Schema + Row Count + Collation)
            if not verbose:
                print(" | Validating...", end="")
            else:
                print("\nRunning QUICK validation...")
            validation_result["validations"]["schema"] = self._validate_schema(
                hadoop_df, databricks_df, auto_cast=auto_cast_types
            )
            validation_result["validations"]["collation"] = self._validate_collation(
                databricks_table
            )
            validation_result["validations"]["row_count"] = self._validate_row_count_optimized(
                hadoop_count, databricks_count, tolerance_threshold
            )

            # Row reconciliation: Find differing rows and validate common subset
            # (Only when tolerance > 0 and difference within reconcile_max_rows limit)
            row_count_passed = validation_result["validations"]["row_count"].get("passed", False)
            row_difference = abs(hadoop_count - databricks_count)

            # Initialize with original DataFrames (will be replaced if reconciliation succeeds)
            reconciled_hadoop_df = hadoop_df
            reconciled_databricks_df = databricks_df
            reconciliation_result = None

            if tolerance_threshold > 0 and row_difference > 0 and row_difference <= tolerance_threshold:
                # Perform reconciliation to find differing rows
                reconciliation_result = self._reconcile_row_differences(
                    hadoop_df=hadoop_df,
                    databricks_df=databricks_df,
                    hadoop_count=hadoop_count,
                    databricks_count=databricks_count,
                    databricks_table=databricks_table,
                    partition=partition,
                    partition_filter_sql=partition_filter_sql,
                    output_dir=reconcile_output_dir,
                    auto_cast=auto_cast_types
                )

                # Update DataFrames to common subset if reconciliation succeeded
                if reconciliation_result.get("reconciled", False):
                    reconciled_hadoop_df = reconciliation_result["common_hadoop_df"]
                    reconciled_databricks_df = reconciliation_result["common_databricks_df"]
                    if not verbose:
                        print(f" | Reconciled to {reconciliation_result['common_count']:,} common rows")
                    else:
                        print(f"   ✓ Reconciled to {reconciliation_result['common_count']:,} common rows")

                validation_result["validations"]["reconciliation"] = reconciliation_result

            # Early exit optimization: If row count doesn't match, skip expensive STANDARD validations
            row_count_passed = validation_result["validations"]["row_count"].get("passed", False)

            # Validation Level 2: STANDARD (+ Statistics + Nulls + Case Variations + Data Sampling)
            if validation_level == "STANDARD":
                if not row_count_passed:
                    # Skip expensive validations when row counts don't match
                    print("   ⏩ Skipping remaining validations (row count mismatch detected)")

                    # Mark all STANDARD validations as skipped
                    skipped_result = {
                        "passed": False,
                        "message": "Skipped due to row count mismatch",
                        "skipped": True
                    }
                    validation_result["validations"]["case_variations"] = skipped_result.copy()
                    validation_result["validations"]["whitespace_issues"] = skipped_result.copy()
                    validation_result["validations"]["empty_strings"] = skipped_result.copy()
                    validation_result["validations"]["statistics"] = skipped_result.copy()
                    validation_result["validations"]["null_analysis"] = skipped_result.copy()
                    validation_result["validations"]["data_sampling"] = skipped_result.copy()
                else:
                    # Row counts match - run all STANDARD validations
                    # Use reconciled DataFrames (common subset if reconciliation ran)
                    if verbose:
                        print("Running STANDARD validation...")
                    validation_result["validations"]["case_variations"] = (
                        self._validate_case_variations(
                            reconciled_hadoop_df,
                            reconciled_databricks_df,
                            validation_result["validations"]["collation"],
                            databricks_table,
                            max_columns_to_check
                        )
                    )
                    validation_result["validations"]["whitespace_issues"] = (
                        self._validate_whitespace_issues(reconciled_hadoop_df, reconciled_databricks_df, -1)  # Check all columns
                    )
                    validation_result["validations"]["empty_strings"] = (
                        self._validate_empty_strings(reconciled_hadoop_df, reconciled_databricks_df, -1)  # Check all columns
                    )
                    validation_result["validations"][
                        "statistics"
                    ] = self._validate_statistics(
                        reconciled_hadoop_df, reconciled_databricks_df, -1, stats_tolerance  # Check all columns
                    )
                    validation_result["validations"]["null_analysis"] = (
                        self._validate_null_patterns(reconciled_hadoop_df, reconciled_databricks_df, -1)  # Check all columns
                    )
                    validation_result["validations"]["data_sampling"] = (
                        self._validate_data_sampling(reconciled_hadoop_df, reconciled_databricks_df, data_sample_size, auto_cast=auto_cast_types)
                    )

            # Calculate overall results (exclude skipped validations from counts)
            validation_result["checks_passed"] = sum(
                1
                for v in validation_result["validations"].values()
                if v.get("passed", False)
            )
            validation_result["checks_failed"] = sum(
                1
                for v in validation_result["validations"].values()
                if not v.get("passed", False) and not v.get("skipped", False)
            )
            validation_result["checks_skipped"] = sum(
                1
                for v in validation_result["validations"].values()
                if v.get("skipped", False)
            )
            validation_result["overall_status"] = self._determine_status(
                validation_result["validations"]
            )
            # Add boolean overall_passed for easier checking
            validation_result["overall_passed"] = validation_result["overall_status"] in ["PASSED", "PASSED_WITH_WARNINGS"]
            validation_result["recommendations"] = self._generate_recommendations(
                validation_result["validations"]
            )

            if not verbose:
                status_symbol = " PASS" if validation_result['overall_status'] == "PASSED" else " FAIL"
                print(status_symbol)
            else:
                print(f"\nValidation complete!")
                print(f"  Status: {validation_result['overall_status']}")

        finally:
            # Cleanup temp table (always runs even if validation fails)
            if temp_table_name and use_temp_table:
                print(f"\n🧹 Cleaning up temp table: {temp_table_name}")
                self.spark.sql(f"DROP TABLE IF EXISTS {temp_table_name}")
                print("   ✅ Temp table dropped")

        return validation_result

    def _validate_schema(self, hadoop_df: DataFrame, databricks_df: DataFrame, auto_cast: bool = False) -> Dict:
        """Validate schema compatibility with type compatibility awareness (Phase 2)

        Args:
            auto_cast: If False (default), ALL type mismatches are incompatible.
                      If True, compatible types (binary→string, etc.) are allowed.
        """
        hadoop_schema = {f.name.lower(): f.dataType for f in hadoop_df.schema.fields}
        databricks_schema = {
            f.name.lower(): f.dataType for f in databricks_df.schema.fields
        }

        matched_columns = set(hadoop_schema.keys()) & set(databricks_schema.keys())
        missing_in_databricks_cols = set(hadoop_schema.keys()) - set(databricks_schema.keys())
        extra_in_databricks_cols = set(databricks_schema.keys()) - set(hadoop_schema.keys())

        # Capture types for missing/extra columns (for better reporting)
        missing_in_databricks = [
            {"column": col, "hadoop_type": hadoop_schema[col].simpleString()}
            for col in missing_in_databricks_cols
        ]
        extra_in_databricks = [
            {"column": col, "databricks_type": databricks_schema[col].simpleString()}
            for col in extra_in_databricks_cols
        ]

        # Check type compatibility for matched columns (Phase 2)
        exact_matches = []
        compatible_types = []
        incompatible_types = []

        for col in matched_columns:
            # Get SQL type names (not DataType object names)
            # Use simpleString() to get "int", "bigint", "smallint", etc.
            h_type = hadoop_schema[col].simpleString()
            d_type = databricks_schema[col].simpleString()

            if h_type == d_type:
                # Exact match - no issue
                exact_matches.append({
                    "column": col,
                    "type": h_type
                })
            else:
                # Types differ - check compatibility
                is_compat, reason = self._is_type_compatible(h_type, d_type, auto_cast)

                if is_compat:
                    compatible_types.append({
                        "column": col,
                        "hadoop_type": h_type,
                        "databricks_type": d_type,
                        "compatibility": reason
                    })
                else:
                    incompatible_types.append({
                        "column": col,
                        "hadoop_type": h_type,
                        "databricks_type": d_type,
                        "incompatibility_reason": reason
                    })

        # Pass if all Hadoop columns exist in Databricks and have compatible types
        # Extra columns in Databricks are OK (just flagged as info)
        # Compatible types are OK (just warnings)
        passed = (
            len(missing_in_databricks_cols) == 0
            and len(incompatible_types) == 0
        )

        return {
            "passed": passed,
            "hadoop_column_count": len(hadoop_schema),
            "databricks_column_count": len(databricks_schema),
            "columns_matched": len(matched_columns),
            "exact_matches": len(exact_matches),
            "compatible_types": compatible_types,
            "incompatible_types": incompatible_types,
            "missing_in_databricks": list(missing_in_databricks),
            "extra_in_databricks": list(extra_in_databricks),
            # Keep old format for backward compatibility
            "type_mismatches": incompatible_types,
            "message": f"Schema: {len(matched_columns)}/{len(hadoop_schema)} columns matched, {len(exact_matches)} exact, {len(compatible_types)} compatible, {len(incompatible_types)} incompatible",
        }

    def _validate_row_count(
        self, hadoop_df: DataFrame, databricks_df: DataFrame, tolerance: float
    ) -> Dict:
        """Validate row counts match within tolerance (DEPRECATED - use _validate_row_count_optimized)"""
        hadoop_count = hadoop_df.count()
        databricks_count = databricks_df.count()
        return self._validate_row_count_optimized(hadoop_count, databricks_count, tolerance)

    def _validate_row_count_optimized(
        self, hadoop_count: int, databricks_count: int, tolerance: float
    ) -> Dict:
        """Validate row counts match exactly (optimized - uses pre-computed counts)"""
        difference = abs(hadoop_count - databricks_count)
        percentage_diff = (
            (difference / hadoop_count * 100) if hadoop_count > 0 else 0
        )

        passed = difference <= tolerance  # Allow difference up to tolerance

        return {
            "passed": passed,
            "hadoop_count": hadoop_count,
            "databricks_count": databricks_count,
            "difference": difference,
            "percentage_diff": percentage_diff,
            "message": f"Row count difference: {difference:,} ({percentage_diff:.4f}%) - Tolerance: {tolerance:,}",
        }

    def _validate_statistics(
        self, hadoop_df: DataFrame, databricks_df: DataFrame, max_columns: int = 10, stats_tolerance: float = 1e-4
    ) -> Dict:
        """Validate column statistics (min, max, mean, stddev) require exact match"""
        # Get numeric columns using isinstance (more reliable than string matching)
        numeric_cols = [
            f.name
            for f in hadoop_df.schema.fields
            if isinstance(f.dataType, (IntegerType, LongType, DoubleType, FloatType, DecimalType, ShortType, ByteType))
        ]

        # Check type compatibility for numeric columns (Phase 2)
        # Use case-insensitive lookup for column names
        h_types = {c.lower(): t for c, t in hadoop_df.dtypes}
        d_types = {c.lower(): t for c, t in databricks_df.dtypes}

        # Map lowercase to original column names for DataFrame access
        h_col_map = {c.lower(): c for c in hadoop_df.columns}
        d_col_map = {c.lower(): c for c in databricks_df.columns}

        compatible_numeric_cols = []
        skipped_cols = []

        for col in numeric_cols:
            col_lower = col.lower()
            if col_lower not in d_types:
                skipped_cols.append((col, h_types[col_lower], None, "column_missing_in_databricks"))
                continue

            # Check if types are compatible for numeric comparison
            h_type = h_types[col_lower]
            d_type = d_types[col_lower]
            is_compat, reason = self._is_type_compatible(h_type, d_type)

            if h_type == d_type or is_compat:
                # Same type or compatible - can compare stats
                compatible_numeric_cols.append(col)
            else:
                # Incompatible - skip this column
                skipped_cols.append((col, h_type, d_type, reason))

        # Randomly sample columns (or use all if max_columns == -1)
        if max_columns == -1 or max_columns >= len(compatible_numeric_cols):
            cols_to_check = compatible_numeric_cols
        else:
            cols_to_check = random.sample(compatible_numeric_cols, min(max_columns, len(compatible_numeric_cols)))

        if max_columns == -1 or max_columns >= len(compatible_numeric_cols):
            print(f"   Checking ALL {len(cols_to_check)} numeric columns (out of {len(compatible_numeric_cols)} compatible, {len(skipped_cols)} skipped)")
        else:
            print(f"   Checking {len(cols_to_check)} randomly sampled numeric columns (out of {len(compatible_numeric_cols)} compatible, {len(skipped_cols)} skipped)")

        # PERFORMANCE OPTIMIZATION: Batch all column aggregations into single scan per dataframe
        # Build aggregation expressions for all columns at once
        hadoop_agg_exprs = []
        databricks_agg_exprs = []

        for col in cols_to_check:
            col_lower = col.lower()
            h_type = h_types[col_lower]
            d_type = d_types[col_lower]

            # Get original column names for DataFrame access
            h_col_name = h_col_map[col_lower]
            d_col_name = d_col_map[col_lower]

            # Apply normalization if needed (cast numeric types to double)
            # Pass target_dtype so binary columns can be cast to match Databricks type
            h_col_expr = self._normalize_column_expr(h_col_name, h_type, target_dtype=d_type) if h_type != d_type else F.col(h_col_name)
            d_col_expr = self._normalize_column_expr(d_col_name, d_type) if h_type != d_type else F.col(d_col_name)

            # Add aggregation expressions with unique aliases
            hadoop_agg_exprs.extend([
                F.min(h_col_expr).alias(f"{col}_min"),
                F.max(h_col_expr).alias(f"{col}_max"),
                F.mean(h_col_expr).alias(f"{col}_mean"),
                F.stddev(h_col_expr).alias(f"{col}_stddev"),
            ])

            databricks_agg_exprs.extend([
                F.min(d_col_expr).alias(f"{col}_min"),
                F.max(d_col_expr).alias(f"{col}_max"),
                F.mean(d_col_expr).alias(f"{col}_mean"),
                F.stddev(d_col_expr).alias(f"{col}_stddev"),
            ])

        # Single scan for all statistics (much faster than per-column scans)
        hadoop_stats_row = hadoop_df.agg(*hadoop_agg_exprs).first() if hadoop_agg_exprs else None
        databricks_stats_row = databricks_df.agg(*databricks_agg_exprs).first() if databricks_agg_exprs else None

        # Extract and compare statistics for each column
        comparisons = []

        for col in cols_to_check:
            col_lower = col.lower()
            h_type = h_types[col_lower]
            d_type = d_types[col_lower]

            # Extract statistics from batched result
            h_stats = {
                "min": float(hadoop_stats_row[f"{col}_min"]) if hadoop_stats_row[f"{col}_min"] is not None else None,
                "max": float(hadoop_stats_row[f"{col}_max"]) if hadoop_stats_row[f"{col}_max"] is not None else None,
                "mean": float(hadoop_stats_row[f"{col}_mean"]) if hadoop_stats_row[f"{col}_mean"] is not None else None,
                "stddev": float(hadoop_stats_row[f"{col}_stddev"]) if hadoop_stats_row[f"{col}_stddev"] is not None else None,
            }

            d_stats = {
                "min": float(databricks_stats_row[f"{col}_min"]) if databricks_stats_row[f"{col}_min"] is not None else None,
                "max": float(databricks_stats_row[f"{col}_max"]) if databricks_stats_row[f"{col}_max"] is not None else None,
                "mean": float(databricks_stats_row[f"{col}_mean"]) if databricks_stats_row[f"{col}_mean"] is not None else None,
                "stddev": float(databricks_stats_row[f"{col}_stddev"]) if databricks_stats_row[f"{col}_stddev"] is not None else None,
            }

            # Compare stats (same logic as before)
            matched = True
            for key in ["min", "max", "mean", "stddev"]:
                if h_stats[key] is not None and d_stats[key] is not None:
                    # Special handling for values close to zero (e.g., stddev of constant column)
                    # Use absolute difference when both values are very small
                    if abs(h_stats[key]) < 1e-10 and abs(d_stats[key]) < 1e-10:
                        # Both very close to zero - use absolute difference
                        if abs(h_stats[key] - d_stats[key]) > 1e-9:
                            matched = False
                            break
                    elif h_stats[key] != 0:
                        # Allow small relative difference for floating point statistics
                        # Mean/stddev computed over different partition orders can vary slightly
                        diff = abs(h_stats[key] - d_stats[key]) / abs(h_stats[key])
                        if diff > stats_tolerance:  # Configurable threshold (default 1e-4 = 0.01%)
                            matched = False
                            break
                    else:
                        # h_stats[key] == 0, check if d_stats is also 0
                        if abs(d_stats[key]) > 1e-10:
                            matched = False
                            break
                elif h_stats[key] != d_stats[key]:  # One is None, other is not
                    matched = False
                    break

            comparisons.append(
                {
                    "column": col,
                    "hadoop_type": h_type,
                    "databricks_type": d_type,
                    "hadoop_stats": h_stats,
                    "databricks_stats": d_stats,
                    "matched": matched,
                }
            )

        passed = all(c.get("matched", False) for c in comparisons) if comparisons else True

        return {
            "passed": passed,
            "comparisons": comparisons,
            "skipped_columns": skipped_cols,
            "message": f"Statistics: {sum(1 for c in comparisons if c.get('matched'))} / {len(comparisons)} columns matched, {len(skipped_cols)} skipped",
        }

    def _validate_null_patterns(
        self, hadoop_df: DataFrame, databricks_df: DataFrame, max_columns: int = 10
    ) -> Dict:
        """Validate null patterns match"""
        # Use case-insensitive column matching
        h_col_map = {c.lower(): c for c in hadoop_df.columns}
        d_col_map = {c.lower(): c for c in databricks_df.columns}

        # Only check columns that exist in both DataFrames
        common_cols_lower = set(h_col_map.keys()) & set(d_col_map.keys())
        all_columns = [h_col_map[c] for c in common_cols_lower]

        # Randomly sample columns (or use all if max_columns == -1)
        if max_columns == -1 or max_columns >= len(all_columns):
            cols_to_check = all_columns
        else:
            cols_to_check = random.sample(all_columns, min(max_columns, len(all_columns)))

        if max_columns == -1 or max_columns >= len(all_columns):
            print(f"   Checking ALL {len(cols_to_check)} columns for null patterns")
        else:
            print(f"   Checking {len(cols_to_check)} randomly sampled columns (out of {len(all_columns)} total)")

        # PERFORMANCE OPTIMIZATION: Batch all null counts into single scan per dataframe
        # Build null count expressions for each DataFrame with correct column names
        h_null_exprs = [
            F.sum(F.when(F.col(col).isNull(), 1).otherwise(0)).alias(f"{col.lower()}_nulls")
            for col in cols_to_check
        ]
        d_null_exprs = [
            F.sum(F.when(F.col(d_col_map[col.lower()]).isNull(), 1).otherwise(0)).alias(f"{col.lower()}_nulls")
            for col in cols_to_check
        ]

        # Single scan for all null counts (much faster than per-column scans)
        hadoop_nulls_row = hadoop_df.agg(*h_null_exprs).first() if h_null_exprs else None
        databricks_nulls_row = databricks_df.agg(*d_null_exprs).first() if d_null_exprs else None

        # Extract and compare null counts for each column
        comparisons = []

        for col in cols_to_check:
            col_lower = col.lower()
            hadoop_nulls = hadoop_nulls_row[f"{col_lower}_nulls"]
            databricks_nulls = databricks_nulls_row[f"{col_lower}_nulls"]

            difference = abs(hadoop_nulls - databricks_nulls)
            matched = difference == 0  # Require exact match

            comparisons.append(
                {
                    "column": col,
                    "hadoop_nulls": hadoop_nulls,
                    "databricks_nulls": databricks_nulls,
                    "difference": difference,
                    "matched": matched,
                }
            )

        passed = all(c.get("matched", False) for c in comparisons)

        return {
            "passed": passed,
            "comparisons": comparisons,
            "message": f"Null patterns: {sum(1 for c in comparisons if c.get('matched'))} / {len(comparisons)} columns matched",
        }

    def _parse_decimal_spec(self, dtype: str):
        """Parse DECIMAL(precision, scale) from type string"""
        m = re.search(r"decimal\s*\(\s*(\d+)\s*,\s*(\d+)\s*\)", dtype.lower())
        return (int(m.group(1)), int(m.group(2))) if m else (38, 18)  # default DECIMAL(38,18)

    def _is_type_compatible(self, src_type: str, tgt_type: str, auto_cast: bool = False):
        """
        Check if source type is compatible with target type (directional).
        Returns (is_compatible: bool, reason: str)

        Args:
            auto_cast: If False (default), only exact matches are compatible.
                      If True, compatible types (binary→string, integer widening, etc.) are allowed.
        """
        s, t = src_type.lower(), tgt_type.lower()
        sb, tb = s.split('(')[0], t.split('(')[0]

        # Exact match - always compatible
        if s == t:
            return (True, 'exact')

        # If auto_cast is False, ALL non-exact matches are incompatible
        if not auto_cast:
            return (False, f'{src_type}_vs_{tgt_type}')

        # === Below only runs if auto_cast=True ===

        # Integer ladder widening (tinyint -> smallint -> int -> bigint)
        int_ladder = ['tinyint', 'smallint', 'int', 'bigint']
        if sb in int_ladder and tb in int_ladder:
            if int_ladder.index(sb) <= int_ladder.index(tb):
                return (True, 'integer_widen')
            else:
                return (False, 'integer_narrow')

        # Float -> Double
        if sb == 'float' and tb == 'double':
            return (True, 'float_to_double')

        # VARCHAR/CHAR -> STRING (safe with trimming)
        if sb in ['varchar', 'char'] and tb == 'string':
            return (True, 'char_to_string')

        # STRING -> VARCHAR/CHAR (risk of truncation - not compatible in Phase 1)
        if sb == 'string' and tb in ['varchar', 'char']:
            return (False, 'string_to_char_risk_truncation')

        # DECIMAL compatibility logic
        if sb == 'decimal' and tb == 'decimal':
            sp, ss = self._parse_decimal_spec(s)  # source precision, scale
            tp, ts = self._parse_decimal_spec(t)  # target precision, scale

            if tp >= sp and ts >= ss:
                return (True, 'decimal_widen')
            elif tp >= sp and ts < ss:
                return (True, 'decimal_round_needed')
            else:
                return (False, 'decimal_overflow_risk')

        # Timestamps (compatible with normalization to epoch)
        if sb.startswith('timestamp') and tb.startswith('timestamp'):
            return (True, 'timestamp_normalized')

        # Date <-> Date
        if sb == 'date' and tb == 'date':
            return (True, 'date')

        # Boolean <-> Integer family (coercible as 0/1)
        if (sb == 'boolean' and tb in int_ladder) or (tb == 'boolean' and sb in int_ladder):
            return (True, 'bool_int_coerce')

        # Binary <-> String: compatible (binary is often UTF8 text stored as bytes in Parquet/Avro)
        # This is a physical representation difference, not a logical type mismatch
        if (sb == 'binary' and tb == 'string') or (sb == 'string' and tb == 'binary'):
            return (True, 'binary_string_cast')

        # Binary -> Timestamp: compatible when auto_cast enabled
        if sb == 'binary' and tb == 'timestamp':
            return (True, 'binary_timestamp_cast')

        # Binary -> Date: compatible when auto_cast enabled
        if sb == 'binary' and tb == 'date':
            return (True, 'binary_date_cast')

        # Bigint -> Timestamp (epoch): compatible when auto_cast enabled
        if sb == 'bigint' and tb.startswith('timestamp'):
            return (True, 'bigint_timestamp_cast')

        # True binary columns (both sides binary) - exact match
        if sb == 'binary' and tb == 'binary':
            return (True, 'binary_exact')

        # Complex types (array, map, struct) - skip in Phase 1
        if sb in ['array', 'map', 'struct'] or tb in ['array', 'map', 'struct']:
            return (False, 'complex_type_phase1_skip')

        # Fallback: incompatible
        return (False, f'{src_type}_vs_{tgt_type}')

    def _check_type_compatibility(self, hadoop_df: DataFrame, databricks_df: DataFrame, auto_cast: bool = False):
        """
        Check type compatibility between all columns.
        Returns dict of {column: (hadoop_type, databricks_type, status, reason)}

        Args:
            auto_cast: If False (default), only exact matches are compatible.
                      If True, compatible types (binary→string, etc.) are allowed.
        """
        # Case-insensitive column mapping
        h_types = {c.lower(): (c, t) for c, t in hadoop_df.dtypes}
        d_types = {c.lower(): (c, t) for c, t in databricks_df.dtypes}

        compatibility = {}

        for col_lower in h_types.keys():
            h_col, h_type = h_types[col_lower]

            if col_lower not in d_types:
                compatibility[h_col] = (h_type, None, 'missing', 'column_not_in_databricks')
                continue

            _, d_type = d_types[col_lower]
            is_compat, reason = self._is_type_compatible(h_type, d_type, auto_cast)

            if h_type.lower() == d_type.lower():
                status = 'exact'
            elif is_compat:
                status = 'compatible'
            else:
                status = 'incompatible'

            compatibility[h_col] = (h_type, d_type, status, reason)

        return compatibility

    def _normalize_column_expr(self, col_name: str, dtype: str, target_dtype: str = None, tz='UTC', round_dp=9):
        """
        Return normalized Column expression for comparison.
        Uses Column API (not SQL strings) for safety.

        Args:
            col_name: Column name
            dtype: Source data type
            target_dtype: Target data type (for binary -> timestamp/date casting)
            tz: Timezone for timestamp normalization
            round_dp: Decimal places for rounding
        """
        c = F.col(col_name)
        dt = dtype.lower().split('(')[0]
        tgt = target_dtype.lower().split('(')[0] if target_dtype else None

        # Strings: trim whitespace, treat empty as null
        if dt in ['varchar', 'char', 'string']:
            c = F.trim(c)
            c = F.when(F.length(c) == 0, F.lit(None)).otherwise(c)
            return c

        # Binary: cast based on target type
        # Binary is often UTF8 text stored as bytes from Sqoop/Avro
        if dt == 'binary':
            # First decode binary as UTF-8 string
            c = c.cast('string')

            # If target is timestamp, check if data is already epoch seconds or timestamp string
            if tgt and tgt.startswith('timestamp'):
                # Check if string is purely numeric (epoch seconds) or contains timestamp format
                # Timestamp strings contain '-' or ':', epoch seconds are all digits
                is_numeric = c.rlike(r'^\d+$')

                # If numeric, cast to bigint (epoch seconds)
                # Otherwise, parse as timestamp string and convert to epoch
                c = F.when(
                    is_numeric,
                    c.cast('bigint')
                ).otherwise(
                    F.unix_timestamp(F.to_timestamp(c))
                )
                return c

            # If target is date, cast string -> date
            # Use F.to_date() which handles invalid formats gracefully (returns NULL)
            if tgt and tgt == 'date':
                c = F.to_date(c)
                return c

            # Default: keep as string with normalization
            c = F.trim(c)
            c = F.when(F.length(c) == 0, F.lit(None)).otherwise(c)
            return c

        # Integers: cast to bigint for uniform comparison
        if dt in ['tinyint', 'smallint', 'int', 'bigint']:
            return c.cast('bigint')

        # Floats/Doubles: round to avoid precision issues
        if dt in ['float', 'double']:
            return F.round(c.cast('double'), round_dp)

        # Decimals: round to common precision
        if dt == 'decimal':
            return F.round(c.cast('double'), round_dp)

        # Booleans: convert to 0/1
        if dt == 'boolean':
            return c.cast('int')

        # Dates: keep as date type
        # Use F.to_date() which handles invalid formats gracefully (returns NULL)
        if dt == 'date':
            return F.to_date(c)

        # Timestamps: normalize to UTC epoch seconds
        # Column is already timestamp type, just convert to epoch seconds
        if dt.startswith('timestamp'):
            return F.unix_timestamp(c)

        # Fallback: return as-is
        return c

    def _validate_data_sampling(
        self, hadoop_df: DataFrame, databricks_df: DataFrame, sample_size: int = 3000, auto_cast: bool = False
    ) -> Dict:
        """
        Sample random rows from Hadoop and check if they exist in Databricks.
        Uses type-aware comparison with compatible columns only.

        Args:
            sample_size: Number of rows to sample for validation (default: 3000)
                        If table has fewer rows, all rows are validated.
            auto_cast: If False (default), only exact-match columns are compared.
                      If True, compatible types are cast for comparison.
        """
        actual_count = hadoop_df.count()

        # Use requested sample size, or all rows if table is smaller
        sample_size = min(sample_size, actual_count)

        print(f"   Randomly sampling {sample_size:,} rows from Hadoop (out of {actual_count:,} total)")

        # Check type compatibility
        print(f"   Checking column type compatibility...")
        compat_map = self._check_type_compatibility(hadoop_df, databricks_df, auto_cast)

        # Filter to compatible columns only
        compatible_cols = [col for col, (_, _, status, _) in compat_map.items()
                          if status in ('exact', 'compatible')]
        incompatible_cols = [(col, h_type, d_type, reason)
                            for col, (h_type, d_type, status, reason) in compat_map.items()
                            if status == 'incompatible']

        print(f"   Compatible columns: {len(compatible_cols)}, Incompatible: {len(incompatible_cols)}")

        if len(compatible_cols) == 0:
            return {
                "passed": False,
                "sample_size": 0,
                "matched_rows": 0,
                "not_found_rows": [],
                "match_rate": 0,
                "columns_checked": 0,
                "columns_skipped": len(incompatible_cols),
                "incompatible_columns": incompatible_cols,
                "sample_preview": [],
                "message": "Data sampling: No compatible columns for comparison",
            }

        # Normalize both dataframes (select only compatible columns with normalization)
        # Use case-insensitive lookup since compatible_cols uses lowercase names
        # but actual DataFrame columns may have different case (e.g., HISTORYID vs historyid)
        h_types = {c.lower(): t for c, t in hadoop_df.dtypes}
        d_types = {c.lower(): t for c, t in databricks_df.dtypes}

        # Map lowercase to original column names for DataFrame access
        h_col_map = {c.lower(): c for c in hadoop_df.columns}
        d_col_map = {c.lower(): c for c in databricks_df.columns}

        # Pass target_dtype so binary columns can be cast to match Databricks type
        h_normalized_exprs = [self._normalize_column_expr(h_col_map[col], h_types[col], target_dtype=d_types[col]).alias(col)
                              for col in compatible_cols]
        d_normalized_exprs = [self._normalize_column_expr(d_col_map[col], d_types[col]).alias(col)
                              for col in compatible_cols]

        hadoop_norm = hadoop_df.select(*h_normalized_exprs)
        databricks_norm = databricks_df.select(*d_normalized_exprs)

        # Random sample from normalized Hadoop data
        sample_fraction_calc = min(sample_size / actual_count, 1.0)

        if sample_fraction_calc >= 1.0:
            # Check ALL rows - skip sampling to avoid Spark's probabilistic behavior
            hadoop_sample_df = hadoop_norm
        else:
            # Sample a fraction of rows
            hadoop_sample_df = hadoop_norm.sample(fraction=sample_fraction_calc, seed=random.randint(1, 10000)).limit(sample_size)

        # Add row number for tracking before any operations
        hadoop_sample_df = hadoop_sample_df.withColumn("__row_num__", F.monotonically_increasing_id())

        # Count actual sample size (Spark's sample() is probabilistic, may return fewer rows)
        actual_sample_size = hadoop_sample_df.count()

        if sample_fraction_calc >= 1.0:
            print(f"   Checking ALL {actual_sample_size:,} rows in Databricks using null-safe JOIN...")
        else:
            print(f"   Checking {actual_sample_size:,} sampled rows in Databricks using null-safe JOIN...")
        print(f"   Matching on ALL {len(compatible_cols)} compatible columns with NULL-safe comparison")

        # Use null-safe JOIN (eqNullSafe) to handle NULL values properly
        # Build join condition: col1 <=> col1 AND col2 <=> col2 AND ... (NULL-safe equality)
        join_conditions = []
        for col in compatible_cols:
            # eqNullSafe (<=> operator) treats NULL == NULL as TRUE
            join_conditions.append(hadoop_sample_df[col].eqNullSafe(databricks_norm[col]))

        # Combine all conditions with AND
        full_join_condition = reduce(and_, join_conditions) if join_conditions else F.lit(True)

        # Find matching rows using LEFT SEMI JOIN (rows in sample that exist in databricks)
        matched_df = hadoop_sample_df.join(
            databricks_norm,
            on=full_join_condition,
            how='left_semi'
        )
        matched_count = matched_df.count()

        # Find non-matching rows using LEFT ANTI JOIN
        not_found_df = hadoop_sample_df.join(
            databricks_norm,
            on=full_join_condition,
            how='left_anti'
        )

        # Collect not found rows (limited to 5 for display) and fetch original row data
        not_found_rows = []
        try:
            # Check if there are any not found rows first
            not_found_count = not_found_df.count()
            not_found_collected = not_found_df.limit(5).collect()

            # Build not_found_rows list with ORIGINAL row data (all columns, not just normalized)
            for idx, row in enumerate(not_found_collected, 1):
                try:
                    row_dict = row.asDict()
                    row_num = row_dict.pop('__row_num__', 0)

                    # Fetch original row from hadoop_df using normalized compatible column values
                    # Build filter condition to find the matching original row
                    h_predicates = []
                    for col in compatible_cols:
                        val = row_dict.get(col)
                        h_norm_col = self._normalize_column_expr(h_col_map[col], h_types[col], target_dtype=d_types[col], tz='UTC')
                        if val is None:
                            h_predicates.append(h_norm_col.isNull())
                        else:
                            h_predicates.append(h_norm_col.eqNullSafe(F.lit(val)))

                    h_combined = reduce(and_, h_predicates) if h_predicates else F.lit(True)
                    hadoop_orig_rows = hadoop_df.filter(h_combined).limit(1).collect()

                    if hadoop_orig_rows:
                        original_row = hadoop_orig_rows[0].asDict()
                        not_found_rows.append({
                            'row_num': idx,
                            'hadoop_row': original_row
                        })
                    else:
                        # Fallback: use normalized values if original not found
                        not_found_rows.append({
                            'row_num': idx,
                            'hadoop_row': row_dict
                        })
                except Exception as row_error:
                    # If fetching individual row fails, still include it with normalized values
                    print(f"   ⚠️  Warning: Failed to fetch original data for unmatched row {idx}: {row_error}")
                    not_found_rows.append({
                        'row_num': idx,
                        'hadoop_row': row_dict if 'row_dict' in locals() else {}
                    })
        except Exception as collect_error:
            import traceback
            print(f"   ⚠️  Warning: Failed to collect unmatched rows: {collect_error}")
            print(f"   Error type: {type(collect_error).__name__}")
            print(f"   Full traceback:")
            traceback.print_exc()
            print(f"   Not_found rows will not be displayed, but match rate is still accurate.")
            not_found_rows = []

        # Get sample preview (first 5 matched rows with BOTH Hadoop and Databricks values)
        # IMPORTANT: Show ALL columns (including incompatible ones) for complete data visibility
        sample_preview = []
        if matched_count > 0:
            # Take first 5 rows from matched (normalized) sample
            matched_sample = matched_df.limit(5).collect()

            for matched_row in matched_sample:
                # Get row number from matched (normalized) sample
                row_num = matched_row['__row_num__']

                # Fetch original Hadoop row using row number
                # This is tricky - we need to match the sampled row back to original
                # Use normalized values to find original row
                h_predicates = []
                for col in compatible_cols:
                    val = matched_row[col]
                    h_norm_col = self._normalize_column_expr(h_col_map[col], h_types[col], target_dtype=d_types[col], tz='UTC')
                    if val is None:
                        h_predicates.append(h_norm_col.isNull())
                    else:
                        h_predicates.append(h_norm_col.eqNullSafe(F.lit(val)))

                h_combined = reduce(and_, h_predicates) if h_predicates else F.lit(True)
                hadoop_orig_rows = hadoop_df.filter(h_combined).limit(1).collect()
                hadoop_row = hadoop_orig_rows[0].asDict() if hadoop_orig_rows else {}

                # Fetch original Databricks row using same normalized filter
                d_predicates = []
                for col in compatible_cols:
                    val = matched_row[col]
                    d_norm_col = self._normalize_column_expr(d_col_map[col], d_types[col], tz='UTC')
                    if val is None:
                        d_predicates.append(d_norm_col.isNull())
                    else:
                        d_predicates.append(d_norm_col.eqNullSafe(F.lit(val)))

                d_combined = reduce(and_, d_predicates) if d_predicates else F.lit(True)
                databricks_orig_rows = databricks_df.filter(d_combined).limit(1).collect()
                databricks_row = databricks_orig_rows[0].asDict() if databricks_orig_rows else {}

                sample_preview.append({
                    'row_num': int(row_num),
                    'matched': True,
                    'hadoop_row': hadoop_row,
                    'databricks_row': databricks_row,
                    'compatible_cols': compatible_cols,
                    'incompatible_cols': [col for col, _, _, _ in incompatible_cols]
                })

        matched_rows = matched_count

        # Data sampling passes ONLY if:
        # 1. 100% of rows found (all sampled rows exist in Databricks), AND
        # 2. No incompatible columns (can validate complete rows)
        all_rows_found = matched_rows == actual_sample_size
        no_incompatible_cols = len(incompatible_cols) == 0
        passed = all_rows_found and no_incompatible_cols

        # Build message
        if not no_incompatible_cols:
            message = f"Data sampling: FAILED - {len(incompatible_cols)} incompatible column(s) prevent complete row validation"
        elif not all_rows_found:
            message = f"Data sampling: FAILED - {matched_rows:,}/{actual_sample_size:,} rows found (requires 100%)"
        else:
            message = f"Data sampling: PASSED - {matched_rows:,}/{actual_sample_size:,} rows found with complete validation"

        return {
            "passed": passed,
            "sample_size": actual_sample_size,
            "matched_rows": matched_rows,
            "not_found_rows": not_found_rows,
            "match_rate": (matched_rows / actual_sample_size * 100) if actual_sample_size > 0 else 0,
            "columns_checked": len(compatible_cols),
            "columns_skipped": len(incompatible_cols),
            "incompatible_columns": incompatible_cols,
            "sample_preview": sample_preview,
            "message": message,
        }

    def _reconcile_row_differences(
        self,
        hadoop_df: DataFrame,
        databricks_df: DataFrame,
        hadoop_count: int,
        databricks_count: int,
        databricks_table: str,
        partition: Optional[Dict[str, Any]],
        partition_filter_sql: Optional[str],
        output_dir: str,
        auto_cast: bool
    ) -> Dict:
        """
        Reconcile row differences between Hadoop and Databricks.

        Finds rows that exist in Hadoop but not in Databricks (missing rows),
        rows that exist in Databricks but not in Hadoop (extra rows), and filters
        both tables to the common subset for validation.

        Args:
            hadoop_df: Hadoop DataFrame
            databricks_df: Databricks DataFrame
            hadoop_count: Pre-computed Hadoop row count
            databricks_count: Pre-computed Databricks row count
            databricks_table: Full Databricks table name
            partition: Partition specification (if any)
            partition_filter_sql: Partition filter SQL (if any)
            output_dir: Directory to save CSV with differing rows
            auto_cast: Whether to apply type casting for comparison

        Returns:
            Dict with:
            - reconciled: bool (True if successful)
            - passed: bool (True if no differences found)
            - missing_count: int (rows in Hadoop not in Databricks)
            - extra_count: int (rows in Databricks not in Hadoop)
            - common_count: int (rows in both)
            - common_hadoop_df: DataFrame (filtered Hadoop)
            - common_databricks_df: DataFrame (filtered Databricks)
            - csv_path: str (path to saved CSV directory)
            - message: str
        """
        from functools import reduce
        from operator import and_
        from pyspark.sql import functions as F

        try:
            # 1. Get compatible columns for matching
            schema_compat = self._check_type_compatibility(
                hadoop_df, databricks_df, auto_cast=auto_cast
            )
            compatible_cols = [col for col, info in schema_compat.items()
                               if info[2] in ["exact", "compatible"]]

            if not compatible_cols:
                return {
                    "reconciled": False,
                    "passed": False,
                    "message": "No compatible columns for row matching"
                }

            # 2. Create column name mappings to handle case differences
            # compatible_cols uses lowercase, but DataFrames may have different casing
            # Map from lowercase to actual column name in each DataFrame
            h_col_map = {c.lower(): c for c in hadoop_df.columns}
            d_col_map = {c.lower(): c for c in databricks_df.columns}

            # Get actual column names for each DataFrame
            h_compatible_cols = [h_col_map[col.lower()] for col in compatible_cols]
            d_compatible_cols = [d_col_map[col.lower()] for col in compatible_cols]

            # 3. Select using actual column names from each DataFrame
            hadoop_norm = hadoop_df.select(*h_compatible_cols)
            databricks_norm = databricks_df.select(*d_compatible_cols)

            # Create case-insensitive schema dictionaries for proper type access
            hadoop_schema_dict = {field.name.lower(): field.dataType for field in hadoop_df.schema.fields}
            databricks_schema_dict = {field.name.lower(): field.dataType for field in databricks_df.schema.fields}

            # 4. Normalize each DataFrame using its own column names
            for i, col_lower in enumerate([c.lower() for c in compatible_cols]):
                h_col = h_compatible_cols[i]
                d_col = d_compatible_cols[i]

                h_type = hadoop_schema_dict[col_lower].simpleString()
                d_type = databricks_schema_dict[col_lower].simpleString()

                # Pass target type so binary columns normalize correctly
                # e.g., binary → timestamp: both sides convert to epoch seconds
                hadoop_norm = hadoop_norm.withColumn(
                    h_col, self._normalize_column_expr(h_col, h_type, target_dtype=d_type)
                )
                databricks_norm = databricks_norm.withColumn(
                    d_col, self._normalize_column_expr(d_col, d_type)
                )

            # 5. Rename Databricks columns to match Hadoop for join
            for h_col, d_col in zip(h_compatible_cols, d_compatible_cols):
                if h_col != d_col:
                    databricks_norm = databricks_norm.withColumnRenamed(d_col, h_col)

            # 6. Build NULL-safe join condition using Hadoop column names
            # (Databricks columns have been renamed to match)
            join_conditions = [
                hadoop_norm[h_col].eqNullSafe(databricks_norm[h_col])
                for h_col in h_compatible_cols
            ]
            full_join_condition = reduce(and_, join_conditions)

            # 4. Find missing rows (in Hadoop, not in Databricks)
            missing_rows_df = hadoop_norm.join(
                databricks_norm, on=full_join_condition, how="left_anti"
            )
            missing_count = missing_rows_df.count()

            # 5. Find extra rows (in Databricks, not in Hadoop)
            extra_rows_df = databricks_norm.join(
                hadoop_norm, on=full_join_condition, how="left_anti"
            )
            extra_count = extra_rows_df.count()

            # 7. Calculate common rows
            common_count = min(hadoop_count, databricks_count) - max(0, missing_count - extra_count)

            # 8. Get common subset using SEMI JOIN on normalized DataFrames
            # These DataFrames have matching rows with compatible columns only
            common_hadoop_df = hadoop_norm.join(
                databricks_norm, on=full_join_condition, how="left_semi"
            )
            common_databricks_df = databricks_norm.join(
                hadoop_norm, on=full_join_condition, how="left_semi"
            )

            # 9. Prepare CSV output
            csv_dirname = self._generate_csv_filename(
                databricks_table, partition, partition_filter_sql
            )
            csv_path = f"{output_dir}/{csv_dirname}"

            # 10. Add source column to identify row type
            missing_with_source = missing_rows_df.withColumn(
                "source", F.lit("Missing in Databricks")
            )
            extra_with_source = extra_rows_df.withColumn(
                "source", F.lit("Extra in Databricks")
            )

            # 11. Combine missing and extra rows
            combined_df = missing_with_source.union(extra_with_source)

            # 12. Save to CSV using Spark (no row limit, single file)
            # .coalesce(1) forces single output file instead of multiple parts
            combined_df.coalesce(1).write.mode("overwrite").option("header", "true").csv(csv_path)

            # 13. Return result
            return {
                "reconciled": True,
                "passed": missing_count == 0 and extra_count == 0,
                "missing_count": missing_count,
                "extra_count": extra_count,
                "common_count": common_count,
                "common_hadoop_df": common_hadoop_df,
                "common_databricks_df": common_databricks_df,
                "csv_path": csv_path,
                "message": f"Found {missing_count:,} missing rows, {extra_count:,} extra rows. Common subset: {common_count:,} rows. Saved to {csv_path}"
            }

        except Exception as e:
            import traceback

            # Extract concise error message
            error_str = str(e)
            error_type = type(e).__name__

            # For Spark errors, try to extract just the root cause
            if "CAST_INVALID_INPUT" in error_str:
                # Extract just the cast error message
                error_msg = "CAST_INVALID_INPUT: Invalid cast during normalization. Check column types and data formats."
            elif len(error_str) > 500:
                # Truncate very long error messages
                error_msg = f"{error_type}: {error_str[:300]}... [truncated, {len(error_str)} chars total]"
            else:
                error_msg = f"{error_type}: {error_str}"

            # Print full error for debugging (but not in result message)
            print(f"\n⚠️  Reconciliation failed with error:")
            print(f"   Error type: {error_type}")
            print(f"   Error message (first 500 chars): {error_str[:500]}")
            if len(error_str) > 500:
                print(f"   ... [error message truncated, {len(error_str)} total characters]")

            return {
                "reconciled": False,
                "passed": False,
                "message": f"Reconciliation failed: {error_msg}",
                "error_type": error_type,
                "full_error": error_str[:1000]  # Store first 1000 chars for debugging
            }

    def _generate_csv_filename(
        self,
        databricks_table: str,
        partition: Optional[Dict[str, Any]],
        partition_filter_sql: Optional[str]
    ) -> str:
        """
        Generate CSV directory name for differing rows.

        Format:
        - Full table: {table_name}_full_differing_rows_{timestamp}
        - Partition: {table_name}_fab=X_year=2024_differing_rows_{timestamp}
        - Filter SQL: {table_name}_filtered_differing_rows_{timestamp}

        Args:
            databricks_table: Full Databricks table name (catalog.schema.table)
            partition: Partition specification dict (if any)
            partition_filter_sql: SQL filter clause (if any)

        Returns:
            Directory name for CSV output (Spark writes to directory)
        """
        from datetime import datetime

        # Extract table name (remove catalog.schema prefix)
        table_parts = databricks_table.split(".")
        table_name = table_parts[-1] if table_parts else databricks_table

        # Build partition suffix
        if partition and isinstance(partition, dict):
            partition_str = "_".join([f"{k}={v}" for k, v in partition.items()])
        elif partition_filter_sql:
            partition_str = "filtered"
        else:
            partition_str = "full"

        # Add timestamp for uniqueness
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")

        return f"{table_name}_{partition_str}_differing_rows_{timestamp}"

    def _get_partition_columns(self, databricks_table: str) -> List[str]:
        """
        Extract partition column names from Databricks table metadata.

        Args:
            databricks_table: Full table name (catalog.schema.table)

        Returns:
            List of partition column names in order, or empty list if not partitioned
        """
        describe_df = self.spark.sql(f"DESCRIBE EXTENDED {databricks_table}")
        partition_section = False
        partition_cols = []

        for row in describe_df.collect():
            col_name = row[0] if row[0] else ""
            if "# Partition Information" in col_name:
                partition_section = True
                continue
            # Skip the header row (# col_name    data_type    comment)
            if partition_section and col_name.startswith("# ") and "col_name" in col_name.lower():
                continue
            # Stop at next section (e.g., # Detailed Table Information)
            if partition_section and col_name.startswith("# "):
                break
            if partition_section and col_name and not col_name.startswith("#"):
                partition_cols.append(col_name)

        return partition_cols

    def _determine_status(self, validations: Dict) -> str:
        """
        Determine overall validation status based on pass/fail/warning checks.

        Returns:
            - "PASSED": All checks passed with no warnings
            - "PASSED_WITH_WARNINGS": All checks passed but some have warnings
            - "FAILED": At least one check failed
        """
        # Count failed checks (excluding warnings)
        failed_checks = [
            name for name, result in validations.items()
            if not result.get("passed", False) and not result.get("warning", False)
        ]

        # Check if any warnings exist
        has_warnings = any(v.get("warning", False) for v in validations.values())

        # Determine status
        if failed_checks:
            return "FAILED"
        elif has_warnings:
            return "PASSED_WITH_WARNINGS"
        else:
            return "PASSED"

    def _validate_collation(self, databricks_table: str) -> Dict:
        """
        Validate collation settings on Databricks string columns.

        Checks if Databricks uses case-insensitive collation (UTF8_BINARY_LCASE)
        which differs from Hadoop's default binary collation (case-sensitive).

        Args:
            databricks_table: Databricks table name

        Returns:
            Dict with validation results
        """
        print("   Checking collation settings...")

        # Get table schema with collation info
        describe_df = self.spark.sql(f"DESCRIBE EXTENDED {databricks_table}")

        non_binary_collations = []
        string_columns_checked = 0

        # Parse the DESCRIBE output to find collation info
        for row in describe_df.collect():
            col_name = row[0] if row[0] else ""
            data_type = row[1] if row[1] else ""

            # Skip metadata rows
            if col_name.startswith("#") or not col_name:
                continue

            # Check if it's a string type column
            is_string_type = any(t in data_type.lower() for t in ["string", "varchar", "char"])
            if is_string_type:
                string_columns_checked += 1

                # Check collation: "string COLLATE UTF8_BINARY_LCASE"
                if "COLLATE" in data_type:
                    collation = data_type.split("COLLATE")[1].strip().split()[0]
                    if collation.upper() != "UTF8_BINARY":
                        non_binary_collations.append({
                            "column": col_name,
                            "collation": collation
                        })

        # Determine pass/fail
        has_issues = len(non_binary_collations) > 0

        return {
            "passed": not has_issues,
            "warning": has_issues,
            "string_columns_checked": string_columns_checked,
            "non_binary_collations": non_binary_collations,
            "message": (
                f"Found {len(non_binary_collations)} columns with non-binary collation"
                if has_issues
                else f"All {string_columns_checked} string columns use binary collation"
            )
        }

    def _validate_case_variations(
        self,
        hadoop_df: DataFrame,
        databricks_df: DataFrame,
        collation_result: Dict,
        databricks_table: str,
        max_columns_to_check: int = 10
    ) -> Dict:
        """
        Detect case variations in string columns that could cause issues with case-insensitive collation.

        IMPORTANT: Case variations only matter if Databricks has case-insensitive collation.
        - If collation is UTF8_BINARY (case-sensitive), case variations are OK
        - If collation is UTF8_BINARY_LCASE (case-insensitive), case variations cause problems

        Args:
            hadoop_df: Hadoop DataFrame
            databricks_df: Databricks DataFrame
            collation_result: Result from _validate_collation() check
            databricks_table: Databricks table name (for getting partition columns)
            max_columns_to_check: Maximum number of string columns to check (-1 for all)

        Returns:
            Dict with validation results
        """
        print("   Checking for case variations in data...")

        # Check if Databricks has case-insensitive collation
        has_case_insensitive_collation = collation_result.get('warning', False)

        # Get partition columns to highlight them
        partition_columns = self._get_partition_columns(databricks_table)

        # Get string columns
        string_columns = [
            f.name for f in hadoop_df.schema.fields
            if f.dataType.simpleString() in ["string", "varchar", "char"]
        ]

        if not string_columns:
            return {
                "passed": True,
                "warning": False,
                "columns_checked": 0,
                "columns_with_variations": [],
                "has_case_insensitive_collation": has_case_insensitive_collation,
                "partition_columns_with_variations": [],
                "message": "No string columns to check"
            }

        # Limit columns if requested
        if max_columns_to_check > 0 and len(string_columns) > max_columns_to_check:
            # Randomly sample columns for better coverage across multiple runs
            string_columns = random.sample(string_columns, max_columns_to_check)

        columns_with_variations = []

        for col in string_columns:
            # Check both Hadoop and Databricks for this column
            for df, source in [(hadoop_df, "hadoop"), (databricks_df, "databricks")]:
                # Count distinct values
                distinct_count = df.select(col).distinct().count()
                lowercase_count = df.select(F.lower(F.col(col)).alias(col)).distinct().count()

                if distinct_count != lowercase_count:
                    # Case variations exist - get examples
                    case_diff = distinct_count - lowercase_count

                    # Find examples of case variations
                    examples_df = (
                        df.select(col)
                        .filter(F.col(col).isNotNull())
                        .groupBy(F.lower(F.col(col)).alias("lower"))
                        .agg(F.collect_set(col).alias("variations"))
                        .filter(F.size("variations") > 1)
                        .limit(3)
                    )

                    examples = [row["variations"] for row in examples_df.collect()]

                    # Mark if this is a partition column
                    is_partition_col = col in partition_columns

                    columns_with_variations.append({
                        "column": col,
                        "source": source,
                        "distinct_values": distinct_count,
                        "distinct_lowercase": lowercase_count,
                        "case_variations": case_diff,
                        "examples": examples[:3],
                        "is_partition_column": is_partition_col
                    })
                    break  # Found variation, no need to check other source

        has_variations = len(columns_with_variations) > 0

        # Check if any partition columns have variations (CRITICAL issue)
        partition_cols_with_variations = [
            col for col in columns_with_variations if col.get('is_partition_column', False)
        ]

        # Only warn if BOTH conditions are true:
        # 1. Databricks has case-insensitive collation AND
        # 2. Data has case variations
        should_warn = has_case_insensitive_collation and has_variations

        # Build message based on conditions
        if has_variations and has_case_insensitive_collation:
            message = f"⚠️  PROBLEM: Found case variations in {len(columns_with_variations)} columns + case-insensitive collation (checked {len(string_columns)} columns)"
        elif has_variations and not has_case_insensitive_collation:
            message = f"✅ Found case variations in {len(columns_with_variations)} columns, but collation is case-sensitive (no problem - checked {len(string_columns)} columns)"
        elif not has_variations and has_case_insensitive_collation:
            message = f"✅ Case-insensitive collation detected, but no case variations in data (no problem - checked {len(string_columns)} columns)"
        else:
            message = f"✅ No case variations found and collation is case-sensitive (checked {len(string_columns)} columns)"

        return {
            "passed": not should_warn,
            "warning": should_warn,
            "columns_checked": len(string_columns),
            "columns_with_variations": columns_with_variations,
            "partition_columns_with_variations": partition_cols_with_variations,
            "has_case_insensitive_collation": has_case_insensitive_collation,
            "message": message
        }

    def _validate_whitespace_issues(
        self,
        hadoop_df: DataFrame,
        databricks_df: DataFrame,
        max_columns_to_check: int = -1
    ) -> Dict:
        """
        Check for whitespace and control character issues in string columns.

        Checks for:
        - Leading/trailing spaces
        - Multiple consecutive spaces
        - Tab characters
        - Non-breaking spaces (U+00A0)
        - Zero-width characters (U+200B, U+FEFF, etc.)

        Args:
            hadoop_df: Hadoop DataFrame
            databricks_df: Databricks DataFrame
            max_columns_to_check: Maximum columns to check (-1 for all)

        Returns:
            Dict with validation results
        """
        print("   Checking for whitespace and control character issues...")

        # Get string columns
        string_columns = [
            f.name for f in hadoop_df.schema.fields
            if f.dataType.simpleString() in ["string", "varchar", "char"]
        ]

        if not string_columns:
            return {
                "passed": True,
                "warning": False,
                "columns_checked": 0,
                "columns_with_issues": [],
                "message": "No string columns to check"
            }

        # Limit columns if requested
        if max_columns_to_check > 0 and len(string_columns) > max_columns_to_check:
            string_columns = random.sample(string_columns, max_columns_to_check)

        columns_with_issues = []

        for col in string_columns:
            # Check Hadoop data (since we're migrating FROM Hadoop)
            df = hadoop_df

            # Count different types of whitespace issues
            total_rows = df.count()

            # Leading/trailing spaces
            trimmed_diff = df.filter(
                F.col(col) != F.trim(F.col(col))
            ).count()

            # Multiple consecutive spaces
            multiple_spaces = df.filter(
                F.col(col).rlike(r'  +')  # Two or more spaces
            ).count()

            # Tab characters
            tabs = df.filter(
                F.col(col).rlike(r'\t')
            ).count()

            # Non-breaking spaces and zero-width chars
            # Non-breaking space: \u00A0
            # Zero-width space: \u200B
            # Zero-width non-joiner: \u200C
            # Zero-width joiner: \u200D
            # BOM: \uFEFF
            special_chars = df.filter(
                F.col(col).rlike(r'[\u00A0\u200B\u200C\u200D\uFEFF]')
            ).count()

            # If any issues found, collect examples
            if trimmed_diff > 0 or multiple_spaces > 0 or tabs > 0 or special_chars > 0:
                examples = []

                # Get example rows (limit to 5)
                if trimmed_diff > 0:
                    leading_trailing = df.filter(
                        F.col(col) != F.trim(F.col(col))
                    ).select(col).limit(5).collect()
                    examples.extend([row[col] for row in leading_trailing])

                if multiple_spaces > 0 and len(examples) < 5:
                    multi_space_rows = df.filter(
                        F.col(col).rlike(r'  +')
                    ).select(col).limit(5 - len(examples)).collect()
                    examples.extend([row[col] for row in multi_space_rows])

                if tabs > 0 and len(examples) < 5:
                    tab_rows = df.filter(
                        F.col(col).rlike(r'\t')
                    ).select(col).limit(5 - len(examples)).collect()
                    examples.extend([row[col] for row in tab_rows])

                # Build issue description
                issue_types = []
                if trimmed_diff > 0:
                    issue_types.append("Leading/trailing spaces")
                if multiple_spaces > 0:
                    issue_types.append("Multiple consecutive spaces")
                if tabs > 0:
                    issue_types.append("Tab characters")
                if special_chars > 0:
                    issue_types.append("Non-breaking/zero-width chars")

                total_affected = max(trimmed_diff, multiple_spaces, tabs, special_chars)

                columns_with_issues.append({
                    "column": col,
                    "issue_types": issue_types,
                    "affected_rows": total_affected,
                    "percentage": round(total_affected / total_rows * 100, 2) if total_rows > 0 else 0,
                    "examples": examples[:5]
                })

        has_issues = len(columns_with_issues) > 0

        if has_issues:
            total_affected = sum(c['affected_rows'] for c in columns_with_issues)
            message = f"Found whitespace issues in {len(columns_with_issues)} columns ({total_affected:,} affected rows)"
        else:
            message = f"No whitespace or control character issues detected (checked {len(string_columns)} columns)"

        return {
            "passed": not has_issues,
            "warning": has_issues,
            "columns_checked": len(string_columns),
            "columns_with_issues": columns_with_issues,
            "message": message
        }

    def _validate_empty_strings(
        self,
        hadoop_df: DataFrame,
        databricks_df: DataFrame,
        max_columns_to_check: int = -1
    ) -> Dict:
        """
        Check for empty strings that should be NULL.

        Hive sometimes blurs empty string and NULL, but Spark keeps them distinct.
        This can cause COUNT, JOIN, and filter behavior differences.

        Args:
            hadoop_df: Hadoop DataFrame
            databricks_df: Databricks DataFrame
            max_columns_to_check: Maximum columns to check (-1 for all)

        Returns:
            Dict with validation results
        """
        print("   Checking for empty strings vs NULL...")

        # Get string columns
        string_columns = [
            f.name for f in hadoop_df.schema.fields
            if f.dataType.simpleString() in ["string", "varchar", "char"]
        ]

        if not string_columns:
            return {
                "passed": True,
                "warning": False,
                "columns_checked": 0,
                "columns_with_empty_strings": [],
                "message": "No string columns to check"
            }

        # Limit columns if requested
        if max_columns_to_check > 0 and len(string_columns) > max_columns_to_check:
            string_columns = random.sample(string_columns, max_columns_to_check)

        columns_with_empty_strings = []

        for col in string_columns:
            # Check Hadoop data
            total_rows = hadoop_df.count()

            # Count empty strings
            empty_count = hadoop_df.filter(F.col(col) == "").count()

            # Count NULLs
            null_count = hadoop_df.filter(F.col(col).isNull()).count()

            # Only report if empty strings exist
            if empty_count > 0:
                total_nullish = empty_count + null_count
                percentage = round(total_nullish / total_rows * 100, 2) if total_rows > 0 else 0

                columns_with_empty_strings.append({
                    "column": col,
                    "empty_string_count": empty_count,
                    "null_count": null_count,
                    "total_nullish": total_nullish,
                    "percentage": percentage
                })

        has_empty_strings = len(columns_with_empty_strings) > 0

        if has_empty_strings:
            total_empty = sum(c['empty_string_count'] for c in columns_with_empty_strings)
            message = f"Found empty strings in {len(columns_with_empty_strings)} columns ({total_empty:,} total empty strings)"
        else:
            message = f"No empty strings found - all nulls properly represented (checked {len(string_columns)} columns)"

        return {
            "passed": not has_empty_strings,
            "warning": has_empty_strings,
            "columns_checked": len(string_columns),
            "columns_with_empty_strings": columns_with_empty_strings,
            "message": message
        }

    def _generate_recommendations(self, validations: Dict) -> List[str]:
        """Generate actionable recommendations"""
        recommendations = []

        # Collation + Case Variation warnings (combined check)
        # Only warn if BOTH conditions are true
        case_var = validations.get("case_variations", {})
        if case_var.get("warning", False):
            # Warning is only set when BOTH conditions are true
            var_cols = case_var.get("columns_with_variations", [])
            recommendations.append(
                f"⚠️  PROBLEM: {len(var_cols)} columns have case variations + case-insensitive collation detected"
            )
            recommendations.append(
                f"   → Fix: Normalize case in Hadoop OR change Databricks collation to UTF8_BINARY"
            )

        # Schema issues
        schema = validations.get("schema", {})
        if not schema.get("passed", True):
            if schema.get("missing_in_databricks"):
                recommendations.append(f"Missing columns in Databricks: {schema['missing_in_databricks']}")
            if schema.get("extra_in_databricks"):
                recommendations.append(f"Extra columns in Databricks: {schema['extra_in_databricks']}")
            if schema.get("type_mismatches"):
                recommendations.append(f"Type mismatches found in {len(schema['type_mismatches'])} columns")

        # Partition issues
        partitions = validations.get("partitions", {})
        if not partitions.get("passed", True) and partitions.get("is_partitioned", False):
            if not partitions.get("partition_columns_match", True):
                recommendations.append(
                    f"Partition column mismatch - Hadoop: {partitions.get('hadoop_partition_columns')}, "
                    f"Databricks: {partitions.get('databricks_partition_columns')}"
                )

            missing_count = partitions.get("missing_count", 0)
            if missing_count > 0:
                recommendations.append(f"Missing partitions in Databricks: {missing_count} partitions not migrated")

            extra_count = partitions.get("extra_count", 0)
            if extra_count > 0:
                recommendations.append(f"Extra partitions in Databricks: {extra_count} partitions not in Hadoop")

        # Row count issues
        if not validations.get("row_count", {}).get("passed", True):
            count = validations["row_count"]
            recommendations.append(
                f"Row count mismatch: {count['difference']:,} rows difference ({count['percentage_diff']:.4f}%)"
            )

        # Per-partition row count issues
        prc = validations.get("partition_row_counts", {})
        if not prc.get("passed", True) and prc.get("is_partitioned", False):
            failed_partitions = [
                c["partition"]
                for c in prc.get("comparisons", [])
                if not c.get("matched", False)
            ]
            if failed_partitions:
                recommendations.append(f"Per-partition row count mismatches in {len(failed_partitions)} partitions")

        # Statistics issues
        if not validations.get("statistics", {}).get("passed", True):
            stats = validations["statistics"]
            # Check if validation was skipped (no comparisons available)
            if not stats.get("skipped", False) and "comparisons" in stats:
                failed_cols = [
                    c["column"]
                    for c in stats["comparisons"]
                    if not c.get("matched", False)
                ]
                recommendations.append(
                    f"Statistics mismatch in columns: {failed_cols}"
                )

        # All passed
        if not recommendations:
            recommendations.append(
                "All validations passed - table migration successful!"
            )

        return recommendations
