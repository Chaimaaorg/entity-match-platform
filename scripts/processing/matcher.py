import sys
import logging
from dataclasses import dataclass, field
from typing import Dict
from helpers import (
    setup_logging,
    get_config,
    get_env,
    create_spark_session,
    load_data_tables,
    validate_datasets,
    normalize_column,
    relative_similarity,
    write_tracing_data,
)
from pyspark.ml import Pipeline
from pyspark.ml.feature import (
    HashingTF,
    MinHashLSH,
    NGram,
    RegexTokenizer,
    SQLTransformer,
    StopWordsRemover,
    Tokenizer,
)
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


# ============================================================================
# Configuration
# ============================================================================
@dataclass
class MatchingConfig:
    """Configuration for matching parameters."""

    lsh_num_hash_tables: int = 3
    hashing_num_features: int = 262144
    min_token_length: int = 1
    lsh_distance_threshold: float = 0.5
    max_candidates_per_record: int = 10
    similarity_threshold: float = 0.65
    weights: Dict[str, float] = field(
        default_factory=lambda: {"name": 0.45, "rc": 0.2, "abbreviation": 0.05, "tax_id": 0.3}
    )


# ============================================================================
# LSH Matching Pipeline
# ============================================================================


class LSHMatcher:
    """Handles LSH-based fuzzy matching."""

    def __init__(self, config: MatchingConfig):
        self.config = config
        self.logger = logging.getLogger(__name__)

    def _build_feature_pipeline(self, company_col: str) -> Pipeline:
        """Build text processing and feature extraction pipeline."""
        return Pipeline(
            stages=[
                SQLTransformer(
                    statement=f"SELECT *, lower(trim({company_col})) AS lower FROM __THIS__"
                ),
                SQLTransformer(
                    statement="""
                SELECT *, translate(lower,
                    'àáâãäåāăąèéêëēĕėęěìíîïĩīĭòóôõöōŏőùúûüũūŭůÿýçćčđñńšž',
                    'aaaaaaaaaeeeeeeeeeeiiiiiiiooooooooouuuuuuuyycccdnnsz'
                ) AS normalized FROM __THIS__
                """
                ),
                Tokenizer(inputCol="normalized", outputCol="token"),
                StopWordsRemover(inputCol="token", outputCol="stop"),
                SQLTransformer(
                    statement="SELECT *, concat_ws(' ', stop) AS concat FROM __THIS__"
                ),
                SQLTransformer(
                    statement="SELECT *, regexp_replace(concat, '[^a-z0-9]', '') AS cleaned FROM __THIS__"
                ),
                RegexTokenizer(
                    pattern="",
                    inputCol="cleaned",
                    outputCol="char",
                    minTokenLength=self.config.min_token_length,
                ),
                NGram(n=2, inputCol="char", outputCol="ngram"),
                HashingTF(
                    inputCol="ngram",
                    outputCol="vector",
                    numFeatures=self.config.hashing_num_features,
                ),
            ]
        )

    def find_candidates(
        self, df_source_a: DataFrame, df_ir: DataFrame, company_col: str
    ) -> DataFrame:
        """Find candidate matches using MinHash LSH."""
        self.logger.info("Building LSH feature vectors...")

        # Build features
        pipeline = self._build_feature_pipeline(company_col)
        transformer = pipeline.fit(df_source_a)

        df_source_a_features = transformer.transform(df_source_a).filter(F.size("ngram") > 0)
        df_ir_features = transformer.transform(df_ir).filter(F.size("ngram") > 0)

        # Apply MinHash LSH
        lsh_model = MinHashLSH(
            inputCol="vector",
            outputCol="lsh",
            numHashTables=self.config.lsh_num_hash_tables,
        ).fit(df_source_a_features)

        similarity_df = lsh_model.approxSimilarityJoin(
            df_source_a_features,
            df_ir_features,
            self.config.lsh_distance_threshold,
            distCol="jaccardDist",
        )

        # Keep top N candidates per source_a record
        window = Window.partitionBy(f"datasetA.{df_source_a.columns[0]}").orderBy(
            "jaccardDist"
        )

        return (
            similarity_df.withColumn("rank", F.row_number().over(window))
            .filter(F.col("rank") <= self.config.max_candidates_per_record)
            .drop("rank")
        )


# ============================================================================
# Scoring & Match Selection
# ============================================================================


class MatchScorer:
    """Handles candidate scoring and best match selection."""

    def __init__(self, config: MatchingConfig):
        self.config = config
        self.logger = logging.getLogger(__name__)

    def score_candidates(
        self, candidates: DataFrame, rc_col: str, abbreviation_col: str, ice_col: str
    ) -> DataFrame:
        """Calculate weighted similarity scores for candidates."""
        self.logger.info("Calculating similarity scores...")

        return (
            candidates
            # Calculate similarities once
            .withColumn(
                "sim_rc",
                relative_similarity(F.col(f"{rc_col}_source_a"), F.col(f"{rc_col}_ir")),
            )
            .withColumn(
                "sim_abbreviation",
                relative_similarity(
                    F.col(f"{abbreviation_col}_source_a"), F.col(f"{abbreviation_col}_ir")
                ),
            )
            .withColumn(
                "sim_tax_id",
                relative_similarity(F.col(f"{ice_col}_source_a"), F.col(f"{ice_col}_ir")),
            )
            # Calculate weighted scores
            .withColumn(
                "score_rc",
                F.when(
                    (F.col(f"{rc_col}_source_a").isNotNull())
                    & (F.col(f"{rc_col}_ir").isNotNull())
                    & (F.col("sim_rc") > self.config.similarity_threshold),
                    F.col("sim_rc") * self.config.weights["rc"],
                ).otherwise(0.0),
            )
            .withColumn(
                "score_abbreviation",
                F.when(
                    (F.col(f"{abbreviation_col}_source_a").isNotNull())
                    & (F.col(f"{abbreviation_col}_ir").isNotNull())
                    & (F.col("sim_abbreviation") > self.config.similarity_threshold),
                    F.col("sim_abbreviation") * self.config.weights["abbreviation"],
                ).otherwise(0.0),
            )
            .withColumn(
                "score_tax_id",
                F.when(
                    (F.col(f"{ice_col}_source_a").isNotNull())
                    & (F.col(f"{ice_col}_ir").isNotNull())
                    & (F.col("sim_tax_id") > self.config.similarity_threshold),
                    F.col("sim_tax_id") * self.config.weights["tax_id"],
                ).otherwise(0.0),
            )
            .withColumn(
                "score_name", (1.0 - F.col("jaccardDist")) * self.config.weights["name"]
            )
            # Total score
            .withColumn(
                "score",
                F.col("score_name")
                + F.col("score_rc")
                + F.col("score_abbreviation")
                + F.col("score_tax_id"),
            )
            .drop("sim_rc", "sim_abbreviation", "sim_tax_id")
        )

    def select_best_matches(self, scored: DataFrame) -> DataFrame:
        """Select best match per source_a record, then deduplicate by IR source_b_id."""
        self.logger.info("Selecting best matches...")

        # Best match per source_a record
        source_a_window = Window.partitionBy("source_a_id").orderBy(
            F.col("score").desc(), F.col("jaccardDist").asc()
        )
        best_per_source_a = (
            scored.withColumn("rank", F.row_number().over(source_a_window))
            .filter(F.col("rank") == 1)
            .drop("rank")
        )

        # Deduplicate by IR source_b_id
        source_b_id_window = Window.partitionBy("source_b_id").orderBy(F.col("score").desc())

        return (
            best_per_source_a.withColumn("source_b_id_rank", F.row_number().over(source_b_id_window))
            .filter(F.col("source_b_id_rank") == 1)
            .drop("source_b_id_rank")
            .select(
                "source_a_id",
                "source_b_id",
                "score",
                "jaccardDist",
                "registration_number_source_a",
                "registration_number_ir",
                "abbreviation_source_a",
                "abbreviation_ir",
                "ice_source_a",
                "ice_ir",
                "rs_source_a",
                "rs_ir",
                F.current_timestamp().alias("match_time"),
            )
        )


# ============================================================================
# Matching Functions
# ============================================================================


def exact_match(df_source_a: DataFrame, df_ir: DataFrame, col_name: str) -> DataFrame:
    """Perform exact matching on normalized column."""
    logger = logging.getLogger(__name__)
    logger.info(f"Performing exact match on {col_name}...")

    df_source_a_norm = normalize_column(df_source_a, col_name, "source_a")
    df_ir_norm = normalize_column(df_ir, col_name, "ir")

    return df_source_a_norm.join(
        df_ir_norm,
        F.col(f"source_a.{col_name}_normalized") == F.col(f"ir.{col_name}_normalized"),
        "inner",
    ).select(
        F.col("source_a.source_a_id"),
        F.col("ir.source_b_id"),
        F.lit(1.0).alias("score"),
        F.lit(0.0).alias("jaccardDist"),
        F.col("source_a.registration_number").alias("registration_number_source_a"),
        F.col("ir.registration_number").alias("registration_number_ir"),
        F.col("source_a.abbreviation").alias("abbreviation_source_a"),
        F.col("ir.abbreviation").alias("abbreviation_ir"),
        F.col("source_a.tax_id").alias("ice_source_a"),
        F.col("ir.tax_id").cast("string").alias("ice_ir"),
        F.col("source_a.name").alias("rs_source_a"),
        F.col("ir.name").alias("rs_ir"),
        F.current_timestamp().alias("match_time"),
    )


def fuzzy_match(
    df_source_a: DataFrame, df_ir: DataFrame, config: MatchingConfig
) -> DataFrame:
    """Perform LSH-based fuzzy matching with scoring."""
    logger = logging.getLogger(__name__)
    logger.info("Performing LSH fuzzy matching...")

    company_col = "name"
    rc_col, abbreviation_col, ice_col = "registration_number", "abbreviation", "tax_id"

    # Prepare minimal datasets for LSH
    df_source_a_prep = df_source_a.select("source_a_id", company_col).filter(
        F.col(company_col).isNotNull()
    )

    df_ir_prep = df_ir.select("source_b_id", company_col).filter(
        F.col(company_col).isNotNull()
    )

    # Find LSH candidates
    matcher = LSHMatcher(config)
    candidates = matcher.find_candidates(df_source_a_prep, df_ir_prep, company_col)

    # Join with full records for scoring
    df_source_a_cols = df_source_a.select(
        "source_a_id",
        F.col(rc_col).alias(f"{rc_col}_source_a"),
        F.col(abbreviation_col).alias(f"{abbreviation_col}_source_a"),
        F.col(ice_col).alias(f"{ice_col}_source_a"),
    )

    df_ir_cols = df_ir.select(
        "source_b_id",
        F.col(rc_col).cast("string").alias(f"{rc_col}_ir"),
        F.col(abbreviation_col).alias(f"{abbreviation_col}_ir"),
        F.col(ice_col).cast("string").alias(f"{ice_col}_ir"),
    )

    candidates_full = (
        candidates.join(
            df_source_a_cols,
            candidates["datasetA.source_a_id"]
            == df_source_a_cols["source_a_id"],
        )
        .join(df_ir_cols, candidates["datasetB.source_b_id"] == df_ir_cols["source_b_id"])
        .select(
            F.col("datasetA.source_a_id"),
            F.col("datasetB.source_b_id"),
            F.col(f"datasetA.{company_col}").alias("rs_source_a"),
            F.col(f"datasetB.{company_col}").alias("rs_ir"),
            f"{rc_col}_source_a",
            f"{rc_col}_ir",
            f"{abbreviation_col}_source_a",
            f"{abbreviation_col}_ir",
            f"{ice_col}_source_a",
            f"{ice_col}_ir",
            "jaccardDist",
        )
    )

    # Score and select best matches
    scorer = MatchScorer(config)
    scored = scorer.score_candidates(candidates_full, rc_col, abbreviation_col, ice_col)
    best_matches = scorer.select_best_matches(scored)
    return best_matches, candidates_full


def match_datasets(
    df_source_a: DataFrame, df_ir: DataFrame, config: MatchingConfig
) -> DataFrame:
    """
    Execute full matching pipeline:
    1. Exact ICE match
    2. Exact RC match on remaining
    3. Fuzzy LSH match on remaining
    """
    logger = logging.getLogger(__name__)
    logger.info("Starting multi-stage matching pipeline...")

    # Stage 1: ICE exact match
    ice_matches = exact_match(df_source_a, df_ir, "tax_id")

    source_a_matched_1 = F.broadcast(ice_matches.select("source_a_id").distinct())
    ir_matched_1 = F.broadcast(ice_matches.select("source_b_id").distinct())

    df_source_a_rem_1 = df_source_a.join(
        source_a_matched_1, "source_a_id", "left_anti"
    ).cache()
    df_ir_rem_1 = df_ir.join(ir_matched_1, "source_b_id", "left_anti").cache()

    logger.info("Stage 1 complete based on ICE matching")

    # Stage 2: RC exact match
    rc_matches = exact_match(df_source_a_rem_1, df_ir_rem_1, "registration_number")

    source_a_matched_2 = F.broadcast(rc_matches.select("source_a_id").distinct())
    ir_matched_2 = F.broadcast(rc_matches.select("source_b_id").distinct())

    df_source_a_rem_2 = df_source_a_rem_1.join(
        source_a_matched_2, "source_a_id", "left_anti"
    ).cache()
    df_ir_rem_2 = df_ir_rem_1.join(ir_matched_2, "source_b_id", "left_anti").cache()

    df_source_a_rem_1.unpersist()
    df_ir_rem_1.unpersist()

    logger.info("Stage 2 complete based on RC matching")

    # Stage 3: LSH fuzzy match
    lsh_matches, candidates = fuzzy_match(df_source_a_rem_2, df_ir_rem_2, config)

    df_source_a_rem_2.unpersist()
    df_ir_rem_2.unpersist()

    logger.info("Stage 3 complete based on LSH fuzzy matching")

    # Combine all matches
    all_matches = ice_matches.unionByName(rc_matches).unionByName(lsh_matches)
    logger.info("Matching pipeline completed successfully")

    return all_matches, candidates


# ============================================================================
# Main
# ============================================================================


def main():
    """Execute matching pipeline."""
    logger = setup_logging()
    spark = None
    df_source_a = None
    df_ir = None
    try:
        logger.info("=" * 60)
        logger.info("Starting Entity Matching Pipeline")
        logger.info("=" * 60)

        # Initialize configuration and environment
        config = get_config()
        env = get_env(sys.argv)
        db = config.get(env, "db")
        db_saving = config.get(env, "db_saving")
        # matching_trace_name = config.get(env, "matching_trace")
        # matching_results_name = config.get(env, "matching_results")

        logger.info(f"Environment: {env}, Database: {db}")
        matching_config = MatchingConfig()

        # Initialize Spark
        spark = create_spark_session("MatchingJob")
        # table_keys = ["dataset_source_a", "dataset_ir", "matching_trace"]
        table_keys = ["dataset_source_a", "dataset_ir"]
        # Load data
        tables = load_data_tables(spark, config, env, db, table_keys)
        # df_source_a, df_ir, matching_trace = (
        #     tables["dataset_source_a"],
        #     tables["dataset_ir"],
        #     tables["matching_trace"],
        # )
        df_source_a, df_ir = (
            tables["dataset_source_a"],
            tables["dataset_ir"],
        )

        # df_source_a = tables["dataset_source_a"].filter(
        #     ~F.col("name").like("%specimen raison_socia2%")
        # )        
        # df_source_a, df_ir = validate_datasets(tables["dataset_source_a"], tables["dataset_ir"])
        df_source_a = df_source_a.cache()
        df_ir = df_ir.cache()
        
        # Execute matching
        matches, all_candidates = match_datasets(df_source_a, df_ir, matching_config)
        # Save results as CSV
        output_dir = "/app/storage/matched"
        
        logger.info(f"Saving matching results as CSV to: {output_dir}")
        
        # Save source_a dataset as CSV
        matches.coalesce(1).write.mode("overwrite").option("header", "true").csv(output_dir)

        # In DataLake env:
        # Save results
        # matches.write.format("orc").mode("append").insertInto(f"{db_saving}.{matching_results_name}")
        # Update tracing table
        # write_tracing_data(
        #     spark, all_candidates, matches, matching_trace, db_saving, matching_trace_name
        # )
        logger.info("=" * 60)
        logger.info("Matching pipeline completed successfully")
        logger.info("=" * 60)

    except Exception as e:
        logger.error(f"Pipeline failed: {str(e)}", exc_info=True)
        raise
    finally:
        # Explicit cleanup
        if df_source_a is not None:
            try:
                df_source_a.unpersist()
            except Exception as e:
                logger.warning(f"Failed to unpersist df_source_a: {e}")
        
        if df_ir is not None:
            try:
                df_ir.unpersist()
            except Exception as e:
                logger.warning(f"Failed to unpersist df_ir: {e}")
        
        if spark is not None:
            spark.stop()


if __name__ == "__main__":
    main()
