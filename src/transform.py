from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F


def clean_batting_scores(scores_df: DataFrame) -> DataFrame:
    """Filter invalid innings, compute strike_rate and milestone category."""
    return (
        scores_df
        .filter(
            F.col("runs").isNotNull()
            & (F.col("runs") >= 0)
            & F.col("balls_faced").isNotNull()
            & (F.col("balls_faced") > 0)
        )
        .dropDuplicates(["match_id", "player_id"])
        .withColumn("strike_rate", F.round((F.col("runs") / F.col("balls_faced")) * 100, 2))
        .withColumn(
            "milestone",
            F.when(F.col("runs") >= 100, "Century")
            .when(F.col("runs") >= 50, "Half-Century")
            .otherwise("Under 50"),
        )
    )


def build_player_leaderboard(scores_df: DataFrame, players_df: DataFrame) -> DataFrame:
    """Aggregate batting stats per player and rank within each team using a Window function."""
    player_stats = (
        scores_df
        .join(players_df, on="player_id", how="inner")
        .groupBy("player_id", "player_name", "team", "role")
        .agg(
            F.count("match_id").alias("innings"),
            F.sum("runs").alias("total_runs"),
            F.sum("balls_faced").alias("total_balls"),
            F.sum(F.when(F.col("is_out") == F.lit(True), 1).otherwise(0)).alias("dismissals"),
            F.max("runs").alias("high_score"),
            F.sum("fours").alias("total_fours"),
            F.sum("sixes").alias("total_sixes"),
        )
        .withColumn(
            "batting_avg",
            F.when(F.col("dismissals") > 0, F.round(F.col("total_runs") / F.col("dismissals"), 2))
            .otherwise(F.col("total_runs").cast("double")),
        )
        .withColumn(
            "overall_strike_rate",
            F.round((F.col("total_runs") / F.col("total_balls")) * 100, 2),
        )
    )

    team_window = Window.partitionBy("team").orderBy(F.col("total_runs").desc())
    return (
        player_stats
        .withColumn("team_rank", F.dense_rank().over(team_window))
        .orderBy(F.col("total_runs").desc())
    )


def build_team_summary_sql(
    spark: SparkSession, scores_df: DataFrame, players_df: DataFrame
) -> DataFrame:
    """Compute team-level batting summary using Spark SQL."""
    scores_df.createOrReplaceTempView("cleaned_scores")
    players_df.createOrReplaceTempView("players")

    return spark.sql(
        """
        SELECT
            p.team,
            COUNT(DISTINCT s.match_id) AS matches_played,
            SUM(s.runs) AS total_runs,
            ROUND(AVG(s.strike_rate), 2) AS avg_strike_rate,
            SUM(s.fours) AS total_fours,
            SUM(s.sixes) AS total_sixes
        FROM cleaned_scores s
        INNER JOIN players p ON s.player_id = p.player_id
        GROUP BY p.team
        ORDER BY total_runs DESC
        """
    )
