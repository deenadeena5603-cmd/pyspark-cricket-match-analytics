from pyspark.sql import DataFrame


def write_partitioned_parquet(df: DataFrame, output_path: str, partition_col: str) -> None:
    """Write a DataFrame to Parquet partitioned by a column."""
    df.write.mode("overwrite").partitionBy(partition_col).parquet(output_path)


def write_csv(df: DataFrame, output_path: str) -> None:
    """Write a single-file CSV with headers for easy inspection."""
    df.coalesce(1).write.mode("overwrite").option("header", "true").csv(output_path)
