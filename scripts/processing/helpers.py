import os
import sys
import shutil
from glob import glob
import logging
import configparser
from typing import Dict, Any, Optional
from datetime import datetime
from pyspark.sql import functions as F
from pyspark.sql import SparkSession, DataFrame

def setup_logging() -> logging.Logger:
    """Configure logging for production."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(levelname)s - %(message)s",
        handlers=[
            logging.FileHandler(
                f'matching_{datetime.now().strftime("%Y%m%d")}.log'
            ),
            logging.StreamHandler(sys.stdout),
        ],
    )
    return logging.getLogger(__name__)


def get_config(filename: str = r"/app/config/config.ini") -> configparser.ConfigParser:
    """Load configuration from file safely."""
    logger = logging.getLogger(__name__)
    try:
        config = configparser.ConfigParser(
            interpolation=configparser.ExtendedInterpolation()
        )
        with open(filename, 'r') as f:
            config.read_file(f)
        logger.info(f"Loaded config from {filename}")
        return config
    except Exception as e:
        logger.error(f"Failed to load config: {e}")
        raise



def get_env(args: list[str]) -> str:
    """Determine environment from args or environment variable."""
    logger = logging.getLogger(__name__)
    default_env_index = 1
    env = os.environ.get("ENV")
    if env:
        logger.info(f"Using ENV variable: {env}")
        return env
    if len(args) < (default_env_index + 1) or args[default_env_index] == "":
        logger.info("No env specified, using default: prd")
        return "prd"
    
    logger.info(f"Using command line arg: {args[0]}")
    return args[default_env_index]


def create_spark_session(name: str) -> SparkSession:
    """Create optimized Spark session."""
    return (
        SparkSession.builder.appName(name)
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.adaptive.skewJoin.enabled", "true")
        .config("spark.sql.adaptive.localShuffleReader.enabled", "true")
        .config("spark.sql.autoBroadcastJoinThreshold", "10485760")  # 10MB
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .getOrCreate()
    )

def load_data_tables(spark, config, env, db, table_keys):
    tables = {}
    for key in table_keys:
        path = config.get(env, key)
        if path.endswith(".csv"):
            tables[key] = spark.read.option("header", "true").csv(path)
        else:
            tables[key] = spark.read.option("header", "true").csv(path)
    return tables


def deduplicate_by_latest(
    df: DataFrame, 
    key_col: str, 
    time_col: str, 
    selected_cols: Optional[list[str]] = None
) -> DataFrame:
    """
    Keep only the latest record per key, selecting specific columns.
    """
    if selected_cols is None:
        selected_cols = [key_col, "name", "abbreviation", "registration_number", "tax_id"]

    # Get latest timestamp per key
    latest = df.groupBy(key_col).agg(F.max(time_col).alias("max_time"))

    # Alias DataFrames to avoid ambiguity
    df_alias = df.alias("df")
    latest_alias = latest.alias("latest")

    # Join back to keep only the latest record
    deduped = (
        df_alias.join(
            F.broadcast(latest_alias),
            (F.col("df." + key_col) == F.col("latest." + key_col)) &
            (F.col("df." + time_col) == F.col("latest.max_time")),
            "inner"
        )
        .select([F.col(f"df.{col}") for col in selected_cols])
        .dropDuplicates()
    )

    return deduped

def save_single_csv(df, output_dir, dataset_name):
    """
    Save a PySpark DataFrame as a single CSV file in Spark-readable format
    """
    logger = logging.getLogger(__name__)
    
    try:
        # Define the output path for Spark directory
        csv_path = os.path.join(output_dir, dataset_name)
        
        # Remove existing directory if it exists (before Spark tries to)
        if os.path.exists(csv_path):
            logger.info(f"Removing existing directory: {csv_path}")
            shutil.rmtree(csv_path, ignore_errors=True)
        
        # Write as single partition with Spark directory structure
        logger.info(f"Writing {dataset_name} to: {csv_path}")
        (df.coalesce(1)
         .write
         .mode("overwrite")
         .option("header", "true")
         .csv(csv_path))
        
        logger.info(f"Successfully saved {dataset_name} to {csv_path}")
        
    except Exception as e:
        logger.error(f"Error saving {dataset_name}: {e}")
        # Clean up on error
        if os.path.exists(csv_path):
            shutil.rmtree(csv_path, ignore_errors=True)
        raise


def save_datasets(df_source_a, df_source_b, df_source_a_name, df_source_b_name):
    """
    Save datasets as single CSV files locally without Hive
    """
    logger = logging.getLogger(__name__)
    
    try:
        # Output directory for CSV files
        output_dir = "/app/storage/processed"
        
        # Create directory if it doesn't exist
        os.makedirs(output_dir, exist_ok=True)
        
        logger.info(f"Saving datasets as single CSV files to: {output_dir}")
        
        # Save source_a dataset as single CSV file
        save_single_csv(df_source_a, output_dir, df_source_a_name)
        
        # Save source_b dataset as single CSV file
        save_single_csv(df_source_b, output_dir, df_source_b_name)
        
        # Success log
        logger.info(f"Datasets saved successfully as single CSV files")
        
    except Exception as e:
        logger.error(f"Error saving datasets: {e}")
        raise

def relative_similarity(col1, col2):
    """Calculate relative Levenshtein similarity between two columns."""
    return F.when(
        (col1.isNull())
        | (col2.isNull())
        | (F.length(col1) == 0)
        | (F.length(col2) == 0),
        F.lit(0.0),
    ).otherwise(
        1.0 - (F.levenshtein(col1, col2) / F.greatest(F.length(col1), F.length(col2)))
    )
        
def normalize_column(df, col_name, alias_name):
    """
    Normalize column: remove spaces, lowercase, remove non-alphanumeric except specific chars
    """
    normalized_df = df.filter(
        F.col(col_name).isNotNull()
        & (F.trim(F.col(col_name).cast("string")) != "")
        & (F.trim(F.col(col_name).cast("string")) != "null")
    ).withColumn(
        f"{col_name}_normalized",
        F.lower(
            F.regexp_replace(
                F.trim(F.col(col_name).cast("string")),
                r"\s+",  # Remove all spaces
                "",
            )
        ),
    )

    return normalized_df.alias(alias_name)


def validate_datasets(df_source_a: DataFrame, df_source_b: DataFrame):
    """Validate input datasets before processing."""
    logger = logging.getLogger(__name__)
    
    # Check for required columns
    required_source_a = ["source_a_id", "name", "registration_number","abbreviation","tax_id"]
    required_ir = ["source_b_id", "name", "registration_number","abbreviation","tax_id"]
    
    missing_source_a = [col for col in required_source_a if col not in df_source_a.columns]
    missing_ir = [col for col in required_ir if col not in df_source_b.columns]
    
    if missing_source_a or missing_ir:
        raise ValueError(f"Missing columns - source_a: {missing_source_a}, IR: {missing_ir}")
    
    # Check for nulls in key columns
    source_a_null_count = df_source_a.filter(F.col("source_a_id").isNull()).count()
    ir_null_count = df_source_b.filter(F.col("source_b_id").isNull()).count()
    
    if source_a_null_count > 0 or ir_null_count > 0:
        logger.warning(f"Null keys found - source_a: {source_a_null_count}, IR: {ir_null_count}")

    return df_source_a, df_source_b

def write_tracing_data(
    spark: SparkSession,
    all_candidates_df: DataFrame,
    matched_df: DataFrame,
    matching_trace_df: DataFrame,
    db: str,
    matching_trace: str,
) -> None:
    """
    Update tracing table with unmatched attempts.
    
    Logic:
    1. Calculate best similarity score per (source_a_id, source_b_id) pair
    2. Exclude already matched hosts
    3. Merge with existing trace data (increment attempts, update max score)
    4. Remove matched hosts from historical data
    5. Atomic table replacement via temp table
    
    Args:
        spark: SparkSession
        all_candidates_df: All candidate pairs with jaccardDist
        matched_df: Successfully matched pairs
        matching_trace_df: Existing trace data
        db: Database name
        matching_trace: Trace table name
    """
    logger = logging.getLogger(__name__)
    
    try:
        logger.info("Starting optimized trace update...")
        current_time = F.current_timestamp()
        
        # Prepare current attempts (best score per pair)
        current_attempts = (
            all_candidates_df
            .select(
                F.col("source_a_id").cast("int"),
                F.col("source_b_id").cast("int"),
                (1 - F.col("jaccardDist").cast("double")).alias("new_score")
            )
            .groupBy("source_a_id", "source_b_id")
            .agg(F.max("new_score").alias("new_score"))
        )
        
        # Broadcast matched hosts for efficient filtering
        matched_hosts = F.broadcast(
            matched_df.select(F.col("source_a_id").cast("int")).distinct()
        )
        
        # Process only new attempts that aren't in existing trace
        new_entries = (
            current_attempts.alias("new")
            .join(matching_trace_df.alias("existing"), ["source_a_id", "source_b_id"], "left_anti")
            .join(matched_hosts, "source_a_id", "left_anti")
            .select(
                "source_a_id",
                "source_b_id",
                F.lit(1).alias("attempts_count"),  # First attempt
                F.col("new.new_score").alias("similarity_score"),
                current_time.alias("last_attempt_date")
            )
        )

        # Update existing entries that have new attempts
        updated_entries = (
            matching_trace_df.alias("existing")
            .join(current_attempts.alias("new"), ["source_a_id", "source_b_id"], "inner")
            .join(matched_hosts, "source_a_id", "left_anti")
            .select(
                "source_a_id",
                "source_b_id",
                (F.col("existing.attempts_count") + 1).alias("attempts_count"),  # Increment attempt
                F.greatest(
                    F.col("new.new_score"),
                    F.coalesce(F.col("existing.similarity_score"), F.lit(0.0))
                ).alias("similarity_score"),
                current_time.alias("last_attempt_date")  # Always update timestamp for new attempts
            )
        )

        # Preserve unchanged entries (existing records with no new attempts)
        unchanged_entries = (
            matching_trace_df.alias("existing")
            .join(current_attempts.alias("new"), ["source_a_id", "source_b_id"], "left_anti")
            .join(matched_hosts, "source_a_id", "left_anti")
            .select(
                "source_a_id",
                "source_b_id",
                "existing.attempts_count",
                F.coalesce(F.col("existing.similarity_score"), F.lit(0.0)).alias("similarity_score"),
                "existing.last_attempt_date"
            )
        )

        # Union all components
        final_trace = new_entries.union(updated_entries).union(unchanged_entries)
        
        # Check for data before writing
        if final_trace.rdd.isEmpty():
            logger.info("No trace data to write.")
            return
        
        # Atomic table swap
        temp_table = f"{matching_trace}_temp"
        
        logger.info("Writing trace records to temporary table...")
        
        final_trace.write.mode("overwrite").format("orc").saveAsTable(
            f"{db}.{temp_table}"
        )
        
        spark.sql(f"DROP TABLE IF EXISTS {db}.{matching_trace}")
        spark.sql(f"ALTER TABLE {db}.{temp_table} RENAME TO {matching_trace}")
        
        logger.info("Trace update complete")
        
    except Exception as e:
        logger.error(f"Trace update failed: {str(e)}", exc_info=True)
        spark.sql(f"DROP TABLE IF EXISTS {db}.{matching_trace}_temp")
        raise