from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import (
    BooleanType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

PLAYERS_SCHEMA = StructType([
    StructField("player_id", StringType(), nullable=False),
    StructField("player_name", StringType(), nullable=False),
    StructField("team", StringType(), nullable=False),
    StructField("role", StringType(), nullable=False),
])

BATTING_SCORES_SCHEMA = StructType([
    StructField("match_id", StringType(), nullable=False),
    StructField("season", IntegerType(), nullable=False),
    StructField("player_id", StringType(), nullable=False),
    StructField("runs", IntegerType(), nullable=True),
    StructField("balls_faced", IntegerType(), nullable=True),
    StructField("fours", IntegerType(), nullable=True),
    StructField("sixes", IntegerType(), nullable=True),
    StructField("is_out", BooleanType(), nullable=True),
])


def read_players(spark: SparkSession, path: str) -> DataFrame:
    """Read raw players CSV with explicit schema."""
    return spark.read.option("header", "true").schema(PLAYERS_SCHEMA).csv(path)


def read_batting_scores(spark: SparkSession, path: str) -> DataFrame:
    """Read raw batting scores CSV with explicit schema."""
    return spark.read.option("header", "true").schema(BATTING_SCORES_SCHEMA).csv(path)
