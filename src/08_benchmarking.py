import csv
import time

from pathlib import Path
from statistics import mean

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


PROCESSED_DIR = Path("data/processed")
REPORTS_DIR = Path("reports")

DATASET_SIZES = [100000, 400000, None]

THREAD_COUNTS = [1, 4]

REPETITIONS = 3
RANDOM_SEED = 42

def create_benchmark_session(threads):
    """Create a Spark session with a specific thread count."""

    spark = (
        SparkSession.builder
        .appName("NYC Pet Services Benchmark")
        .master(f"local[{threads}]")
        .config("spark.sql.shuffle.partitions", "16")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    print(f"\nSpark master: {spark.sparkContext.master}")

    return spark

def prepare_benchmark_dataset(spark, target_size):
    """Load and sample the cleaned licensing dataset."""

    input_path = PROCESSED_DIR / "dog_licensing"

    df = spark.read.parquet(
        input_path.resolve().as_uri()
    )

    total_records = df.count()

    # Sample without replacement for smaller experiments.
    if target_size is not None:

        fraction = min(target_size / total_records, 1.0)

        df = df.sample(
            withReplacement=False,
            fraction=fraction,
            seed=RANDOM_SEED
        )

    # Keep the input partition count consistent.
    df = df.repartition(16)

    # Prepare the data before starting our timer.
    df.cache()

    actual_records = df.count()

    print(f"\nTarget records: {target_size or 'Full dataset'}")
    print(f"Actual records: {actual_records}")
    print(f"Input partitions: {df.rdd.getNumPartitions()}")

    return df, actual_records

def run_workload(df):
    """Run a representative licensing aggregation."""

    result = df.groupBy("zipcode").agg(
        F.count("*").alias("license_records"),

        F.countDistinct("breed").alias("distinct_breeds"),

        F.avg("birth_year").alias("avg_birth_year")

    ).orderBy(
        F.desc("license_records"),
        F.asc("zipcode")
    )

    # Trigger execution of the complete aggregation.
    return result.collect()

def benchmark_configuration(df, actual_records, threads):
    """Repeat the workload and record execution times."""

    execution_times = []

    # Warm up Spark before collecting measurements.
    expected_result = run_workload(df)

    for repetition in range(1, REPETITIONS + 1):

        start_time = time.perf_counter()

        result = run_workload(df)

        elapsed_time = time.perf_counter() - start_time

        # Check that repeated runs produce the same results.
        if result != expected_result:
            raise ValueError("Inconsistent benchmark results.")

        execution_times.append(elapsed_time)

        print(
            f"Run {repetition}: "
            f"{elapsed_time:.4f} seconds"
        )

    average_time = mean(execution_times)

    print(f"Average execution time: {average_time:.4f} seconds")

    return {
        "input_records": actual_records,
        "threads": threads,
        "input_partitions": df.rdd.getNumPartitions(),
        "output_zipcodes": len(expected_result),
        "run_1_seconds": round(execution_times[0], 4),
        "run_2_seconds": round(execution_times[1], 4),
        "run_3_seconds": round(execution_times[2], 4),
        "average_seconds": round(average_time, 4)
    }

def save_benchmark_results(results):
    """Save performance measurements for our report."""

    REPORTS_DIR.mkdir(parents=True, exist_ok=True)

    output_path = REPORTS_DIR / "benchmark_results.csv"

    with open(
        output_path,
        "w",
        newline="",
        encoding="utf-8"
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=list(results[0].keys())
        )

        writer.writeheader()
        writer.writerows(results)

    print(f"\nBenchmark results saved to: {output_path}")

def main():

    results = []

    for threads in THREAD_COUNTS:

        spark = create_benchmark_session(threads)

        try:

            for target_size in DATASET_SIZES:

                print("\n" + "=" * 50)
                print("Running benchmark configuration")
                print("=" * 50)

                df, actual_records = prepare_benchmark_dataset(
                    spark,
                    target_size
                )

                try:

                    result = benchmark_configuration(
                        df,
                        actual_records,
                        threads
                    )

                    result["target_records"] = (
                        target_size or "full"
                    )

                    results.append(result)

                finally:
                    df.unpersist()

        finally:
            spark.stop()

    save_benchmark_results(results)

    print("\nPerformance benchmarking complete!")


if __name__ == "__main__":
    main()