import os
import sys

import pytest
from pyspark.sql import SparkSession

from src.extract import BATTING_SCORES_SCHEMA, PLAYERS_SCHEMA
from src.transform import (
    build_player_leaderboard,
    build_team_summary_sql,
    clean_batting_scores,
)


@pytest.fixture(scope="session")
def spark() -> SparkSession:
    """Provide a shared local SparkSession for cricket analytics tests."""
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    session = (
        SparkSession.builder
        .appName("CricketAnalyticsTests")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def test_clean_batting_scores_filters_negative_and_computes_metrics(spark: SparkSession) -> None:
    """Verify negative runs are dropped and strike_rate + milestone are computed."""
    rows = [
        ("M1", 2026, "P1", 100, 50, 10, 4, False),
        ("M2", 2026, "P1", -5, 10, 0, 0, True),
    ]
    df = spark.createDataFrame(rows, schema=BATTING_SCORES_SCHEMA)
    cleaned = clean_batting_scores(df).collect()

    assert len(cleaned) == 1
    assert cleaned[0]["strike_rate"] == 200.0
    assert cleaned[0]["milestone"] == "Century"


def test_player_leaderboard_and_team_sql(spark: SparkSession) -> None:
    """Verify Window team ranking and Spark SQL team summary."""
    players = spark.createDataFrame(
        [
            ("P1", "Virat Kohli", "RCB", "Batsman"),
            ("P2", "Faf du Plessis", "RCB", "Batsman"),
        ],
        schema=PLAYERS_SCHEMA,
    )
    scores = clean_batting_scores(
        spark.createDataFrame(
            [
                ("M1", 2026, "P1", 80, 40, 8, 2, True),
                ("M1", 2026, "P2", 50, 40, 5, 1, True),
            ],
            schema=BATTING_SCORES_SCHEMA,
        )
    )

    leaderboard = {row["player_id"]: row for row in build_player_leaderboard(scores, players).collect()}
    assert leaderboard["P1"]["team_rank"] == 1
    assert leaderboard["P2"]["team_rank"] == 2
    assert leaderboard["P1"]["batting_avg"] == 80.0

    team_summary = build_team_summary_sql(spark, scores, players).collect()
    assert len(team_summary) == 1
    assert team_summary[0]["team"] == "RCB"
    assert team_summary[0]["total_runs"] == 130
