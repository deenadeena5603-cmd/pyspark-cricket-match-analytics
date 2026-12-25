import argparse
from pathlib import Path

from src.extract import read_batting_scores, read_players
from src.load import write_csv, write_partitioned_parquet
from src.spark_session import get_spark_session
from src.transform import (
    build_player_leaderboard,
    build_team_summary_sql,
    clean_batting_scores,
)


def run_pipeline(keep_ui: bool = False) -> None:
    """Run the end-to-end Cricket Match Analytics PySpark pipeline."""
    base_dir = Path(__file__).resolve().parent
    raw_dir = base_dir / "data" / "raw"
    processed_dir = base_dir / "data" / "processed"

    spark = get_spark_session()
    try:
        ui_url = spark.sparkContext.uiWebUrl
        if ui_url:
            print(f"Spark Web UI running at: {ui_url}")

        print("=== 1. EXTRACT: Reading raw cricket CSVs ===")
        players_df = read_players(spark, str(raw_dir / "players.csv"))
        scores_df = read_batting_scores(spark, str(raw_dir / "batting_scores.csv"))
        print(f"Raw players: {players_df.count()} | Raw innings: {scores_df.count()}")

        print("\n=== 2. TRANSFORM: Cleaning scores & computing analytics ===")
        cleaned_scores_df = clean_batting_scores(scores_df)
        print(f"Cleaned innings: {cleaned_scores_df.count()}")
        cleaned_scores_df.show(truncate=False)

        leaderboard_df = build_player_leaderboard(cleaned_scores_df, players_df)
        print("Player Batting Leaderboard (with Team Rank):")
        leaderboard_df.show(truncate=False)

        team_summary_df = build_team_summary_sql(spark, cleaned_scores_df, players_df)
        print("Team Summary (Spark SQL):")
        team_summary_df.show(truncate=False)

        print("\n=== 3. LOAD: Writing partitioned Parquet & CSV outputs ===")
        write_partitioned_parquet(
            cleaned_scores_df,
            str(processed_dir / "cleaned_scores_by_season_parquet"),
            partition_col="season",
        )
        write_csv(leaderboard_df, str(processed_dir / "player_leaderboard_csv"))
        write_csv(team_summary_df, str(processed_dir / "team_summary_csv"))
        print("Cricket analytics pipeline completed successfully!")

        if keep_ui:
            print(f"\nSpark Dashboard is live at: {ui_url or 'http://localhost:4040'}")
            input("Press Enter to stop Spark and close the dashboard...")
    finally:
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run the Cricket Match Analytics PySpark pipeline.")
    parser.add_argument(
        "--keep-ui",
        action="store_true",
        help="Keep the Spark Web UI alive after the pipeline finishes until Enter is pressed.",
    )
    args = parser.parse_args()
    run_pipeline(keep_ui=args.keep_ui)
