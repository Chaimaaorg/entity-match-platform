from helpers import (
    setup_logging,
    get_env,
    get_config,
    create_spark_session,
    load_data_tables,
    save_datasets,
    deduplicate_by_latest,
)
import sys
import os

# Add parent directory to path
current_dir = os.path.dirname(os.path.abspath(__file__))
parent_dir = os.path.dirname(os.path.dirname(current_dir))
sys.path.insert(0, parent_dir)

from scripts.data_sourcing.external_data import enrich_clients_dataframe
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from typing import Tuple
import sys
import logging


def filter_matched_records(
    source_b_entities: DataFrame, source_a_entities: DataFrame, matched_records: DataFrame
) -> Tuple[DataFrame, DataFrame]:
    """
    Remove already matched records from both datasets.
    Returns only unmatched records for processing.
    """
    logger = logging.getLogger(__name__)

    if matched_records.isEmpty():
        logger.info("No previous matches - processing all data")
        return source_b_entities, source_a_entities

    try:
        # Cache matched IDs for reuse and broadcast (typically small)
        matched_source_b_id = F.broadcast(matched_records.select("source_b_id").distinct())
        matched_num_person = F.broadcast(
            matched_records.select("source_a_id").distinct()
        )

        # Filter both datasets using anti-joins
        source_b_entities_filtered = source_b_entities.join(
            matched_source_b_id, on="source_b_id", how="left_anti"
        )
        personne_filtered = source_a_entities.join(
            matched_num_person, on="source_a_id", how="left_anti"
        )

        logger.info("Filtered out matched records successfully")
        return source_b_entities_filtered, personne_filtered

    except Exception as e:
        logger.error(f"Error filtering matched records: {e}")
        return source_b_entities, source_a_entities


def filter_by_source_b_recency(
    source_b_entities: DataFrame, source_a_entities: DataFrame, matching_trace: DataFrame
) -> DataFrame:
    """
    Apply conditional filtering based on source_b data recency:
    - Recent source_b data: process all unmatched source_a records
    - Stale source_b data: process only never-attempted source_a records
    """
    logger = logging.getLogger(__name__)

    # Check for current month source_b data
    has_recent_data = not source_b_entities.filter(
        (F.month(F.col("time")) == F.month(F.current_date()))
        & (F.year(F.col("time")) == F.year(F.current_date()))
    ).isEmpty()

    if has_recent_data:
        logger.info("Recent source_b data found - processing all unmatched records")
        return source_a_entities

    # No recent source_b - filter out previously attempted source_a records
    logger.info("No recent source_b data - excluding previously attempted source_a records")
    attempted_ids = F.broadcast(matching_trace.select("source_a_id").distinct())
    return source_a_entities.join(attempted_ids, on="source_a_id", how="left_anti")



def prepare_source_b_data(source_b_entities: DataFrame) -> DataFrame:
    """
    Prepare source_b dataset with standardized columns.
    Returns: source_b_id, name, abbreviation, registration_number, ice
    """
    if source_b_entities.isEmpty():
        return source_b_entities.sparkSession.createDataFrame(
            [],
            "source_b_id string, name string, abbreviation string, registration_number string, ice string",
        )
    
    # Create standardized columns
    standardized = source_b_entities.select(
        F.col("source_b_id"),
        F.trim(F.lower(F.col("name"))),
        F.trim(F.lower(F.col("abbreviation"))),
        F.trim(F.lower(F.col("registration_number"))),
        F.col("tax_id"),
        F.col("time"),
    )

    # Keep only most recent record per source_b_id
    result = deduplicate_by_latest(
        df=standardized, key_col="source_b_id", time_col="time"
    )

    return result


def prepare_source_a_data(spark: SparkSession, source_a_entities: DataFrame) -> DataFrame:
    """
    Prepare source_a dataset with standardized columns.
    Returns: source_a_id, name, abbreviation, registration_number, ice
    """
    if source_a_entities.isEmpty():
        return spark.createDataFrame(
            [],
            "source_a_id string, name string, abbreviation string, registration_number string, ice string",
        )

    # Create standardized columns
    standardized = source_a_entities.select(
        F.col("source_a_id"),
        F.lower(
            F.concat(
                F.trim(F.col("raisoc1_nom").cast("string")),
                F.trim(F.col("raisoc2_prenom").cast("string")),
            )
        ).alias("name"),
        F.trim(F.lower(F.col("abbreviation"))).alias("abbreviation"),
        F.lower(
            F.concat(
                F.trim(F.col("no_rgcom").cast("string")),
                F.trim(F.col("location_code").cast("string")),
            )
        ).alias("registration_number"),
        F.col("tax_id"),
        F.col("time"),
    )

    # Keep only most recent record per source_a_id
    result = deduplicate_by_latest(
        df=standardized, key_col="source_a_id", time_col="time"
    )
    return result


def main():
    """Main data preparation pipeline."""
    logger = setup_logging()
    spark = None

    try:
        logger.info("Starting data preparation process")

        # Initialize environment
        config = get_config()
        env = get_env(sys.argv)
        db = config.get(env, "db")
        db_saving = config.get(env, "db_saving")

        logger.info(f"Environment: {env}, Database: {db}")
        df_source_a_name = config.get(env, "dataset_source_a")
        df_source_b_name = config.get(env, "dataset_source_b")
        # Create Spark session
        spark = create_spark_session("DataPreparationJob")

        # Load all required tables
        logger.info("Loading data tables")
        table_keys = [
            "source_b_entities",
            "source_a_entities",
            "matching_results",
            "matching_trace",
        ]
        tables = load_data_tables(spark, config, env, db, table_keys)

        # Step 1: Filter out already matched records
        logger.info("Filtering matched records")
        source_b_entities, source_a_entities = filter_matched_records(
            tables["source_b_entities"],
            tables["source_a_entities"],
            tables["matching_results"],
        )

        # Step 2: Apply recency-based filtering for source_a
        logger.info("Applying recency-based filtering")
        source_a_entities = filter_by_source_b_recency(
            source_b_entities, source_a_entities, tables["matching_trace"]
        )
        source_b_entities = tables["source_b_entities"]
        source_a_entities = tables["source_a_entities"]

        # Cache as it will be used multiple times
        source_a_entities = source_a_entities.cache()

        # Step 4: Prepare source_b dataset
        logger.info("Preparing source_b dataset")
        df_source_b = prepare_source_b_data(source_b_entities)

        # Step 5: Prepare source_a dataset
        logger.info("Preparing source_a dataset")
        df_source_a = prepare_source_a_data(spark, source_a_entities)

        # Data Sourcng: Enrich source_a data with external information
        logger.info("Enriching source_a dataset with external data")
        df_clients_pd = df_source_a.toPandas()
        enriched_pd = enrich_clients_dataframe(df_clients_pd)

        # Reconvertir vers Spark
        df_source_a_enriched = spark.createDataFrame(enriched_pd)
        
        # Step 6: Save results
        logger.info("Saving datasets")
        # save_datasets(spark,df_source_a, df_source_b, df_source_a_name, df_source_b_name, db_saving)
        df_source_a_name = "df_source_a_out"
        df_source_b_name = "df_source_b_out"
        save_datasets(df_source_a_enriched, df_source_b, df_source_a_name, df_source_b_name)

        logger.info("Data preparation completed successfully")

    except Exception as e:
        logger.error(f"Error in main process: {e}", exc_info=True)
        raise

    finally:
        if spark is not None:
            spark.catalog.clearCache()
            spark.stop()


if __name__ == "__main__":
    main()
