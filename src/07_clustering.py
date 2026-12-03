from pathlib import Path

from pyspark.sql import functions as F

from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator

from ingest_profile import create_spark_session


FINAL_DIR = Path("data/final")

FEATURE_COLUMNS = [
    "active_license_records",
    "median_household_income",
    "total_pet_service_per_1000_licenses",
    "nearest_veterinary_km",
    "nearest_pet_store_km",
    "nearest_grooming_km"
]

K_VALUES = [2, 3, 4, 5]

RANDOM_SEED = 42

def load_ranking_dataset(spark):
    """Load our eligible geographic areas for clustering."""

    input_path = FINAL_DIR / "nyc_service_rankings"

    if not input_path.exists():
        raise FileNotFoundError(
            f"Ranking dataset not found: {input_path}"
        )

    df = spark.read.parquet(
        input_path.resolve().as_uri()
    )

    print(f"\nLoaded records: {df.count()}")
    print(f"Loaded columns: {len(df.columns)}")

    return df

def prepare_features(df):
    """Combine and standardize our clustering features."""

    print("\nPreparing clustering features...")

    # Check for missing or invalid feature values.
    for column in FEATURE_COLUMNS:

        invalid_count = df.filter(
            F.col(column).isNull()
            | F.isnan(F.col(column).cast("double"))
        ).count()

        print(f"{column}: {invalid_count} invalid values")

        if invalid_count > 0:
            raise ValueError(
                f"Invalid clustering feature: {column}"
            )

    # MLlib expects numerical features in a single vector.
    assembler = VectorAssembler(
        inputCols=FEATURE_COLUMNS,
        outputCol="features"
    )

    assembled = assembler.transform(df)

    # Standardize features so larger numerical values,
    # such as income, don't dominate the clustering.
    scaler = StandardScaler(
        inputCol="features",
        outputCol="scaled_features",
        withMean=True,
        withStd=True
    )

    scaler_model = scaler.fit(assembled)

    scaled = scaler_model.transform(assembled)

    print("\nSample clustering features:")

    scaled.select(
        "zipcode",
        "features",
        "scaled_features"
    ).show(5, truncate=False)

    return scaled

def train_clustering_models(df):
    """Train K-means models and compare silhouette scores."""

    evaluator = ClusteringEvaluator(
        featuresCol="scaled_features",
        predictionCol="cluster",
        metricName="silhouette",
        distanceMeasure="squaredEuclidean"
    )

    best_model = None
    best_score = float("-inf")
    best_k = None

    print("\nTraining K-means models...")

    for k in K_VALUES:

        # Train a model with the current number of clusters.
        kmeans = KMeans(
            k=k,
            seed=RANDOM_SEED,
            featuresCol="scaled_features",
            predictionCol="cluster"
        )

        model = kmeans.fit(df)

        # Assign each geographic area to a cluster.
        predictions = model.transform(df)

        score = evaluator.evaluate(predictions)

        print(f"k = {k}: silhouette score = {score:.4f}")

        # Keep the model with the highest silhouette score.
        if score > best_score:
            best_model = model
            best_score = score
            best_k = k

    print(f"\nSelected k: {best_k}")
    print(f"Best silhouette score: {best_score:.4f}")

    return best_model, best_k, best_score

def summarize_clusters(df):
    """Summarize the characteristics of each cluster."""

    print("\nCluster summary:")

    summary = df.groupBy("cluster").agg(
        F.count("*").alias("area_count"),

        F.round(
            F.avg("active_license_records"), 2
        ).alias("avg_license_records"),

        F.round(
            F.avg("median_household_income"), 2
        ).alias("avg_income"),

        F.round(
            F.avg("total_pet_service_per_1000_licenses"), 2
        ).alias("avg_service_availability"),

        F.round(
            F.avg("nearest_veterinary_km"), 2
        ).alias("avg_veterinary_km"),

        F.round(
            F.avg("nearest_pet_store_km"), 2
        ).alias("avg_pet_store_km"),

        F.round(
            F.avg("nearest_grooming_km"), 2
        ).alias("avg_grooming_km")

    ).orderBy("cluster")

    summary.show(truncate=False)

    return summary

def save_clustering_results(spark, clustered, summary):
    """Save cluster assignments and summaries for Tableau."""

    FINAL_DIR.mkdir(parents=True, exist_ok=True)

    # Remove ML feature vectors from our analytical output.
    results = clustered.drop(
        "features",
        "scaled_features"
    )

    results_path = FINAL_DIR / "nyc_clustered_areas"

    results.coalesce(1).write.mode("overwrite").parquet(
        results_path.resolve().as_uri()
    )

    # Load all geographic areas, including excluded areas.
    analytical = spark.read.parquet(
        (FINAL_DIR / "nyc_service_metrics").resolve().as_uri()
    )

    # Add rankings and cluster assignments to our full dataset.
    new_columns = [
        column for column in results.columns
        if column not in analytical.columns
    ]

    comprehensive = analytical.join(
        results.select("zipcode", *new_columns),
        on="zipcode",
        how="left"
    )

    if comprehensive.count() != analytical.count():
        raise ValueError("Unexpected row count after clustering join.")

    # Export our comprehensive dataset for Tableau.
    csv_path = FINAL_DIR / "nyc_clustered_areas_csv"

    comprehensive.coalesce(1).write.mode("overwrite").option(
        "header", True
    ).csv(
        csv_path.resolve().as_uri()
    )

    # Save the cluster-level averages for our report.
    summary_path = FINAL_DIR / "cluster_summary_csv"

    summary.coalesce(1).write.mode("overwrite").option(
        "header", True
    ).csv(
        summary_path.resolve().as_uri()
    )

    print(f"\nClustered records: {results.count()}")
    print(f"Comprehensive records: {comprehensive.count()}")
    print(f"Comprehensive columns: {len(comprehensive.columns)}")
    print(f"Cluster summary records: {summary.count()}")

    print("\nClustering exports complete!")

def main():

    spark = create_spark_session()

    try:

        df = load_ranking_dataset(spark)

        prepared = prepare_features(df)

        # Cache the prepared data since we're training
        # multiple models using the same features.
        prepared.cache()

        print(f"\nPrepared records: {prepared.count()}")

        best_model, best_k, best_score = (
            train_clustering_models(prepared)
        )

        clustered = best_model.transform(prepared)

        clustered.cache()

        print(f"\nClustered records: {clustered.count()}")

        summary = summarize_clusters(clustered)

        print("\nSample cluster assignments:")

        clustered.select(
            "zipcode",
            "cluster",
            "active_license_records",
            "median_household_income",
            "total_pet_service_count"
        ).orderBy("cluster", "zipcode").show(20)

        save_clustering_results(spark, clustered, summary)
        clustered.unpersist()
        prepared.unpersist()

        print("\nClustering analysis complete!")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()