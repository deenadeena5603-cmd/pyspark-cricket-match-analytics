# Cricket Match Analytics (PySpark)

An end-to-end Apache Spark (PySpark) analytics project that processes cricket batting scorecards using DataFrames, Window functions, Spark SQL, and season-partitioned Parquet output.

## Key Spark Concepts Used
- **Explicit Schemas (`StructType`)** in [src/extract.py](src/extract.py)
- **Data Cleaning & Conditional Columns (`when`/`otherwise`)** in [src/transform.py](src/transform.py)
- **Window Functions (`Window.partitionBy` + `dense_rank`)** for team-wise player rankings
- **Spark SQL (`createOrReplaceTempView` + `spark.sql`)** for team summaries
- **Partitioned Parquet (`partitionBy("season")`)** in [src/load.py](src/load.py)

## How to Run (from `cricket-analytics/`)

Activate the virtual environment from the parent folder:
```powershell
cd "c:\Users\deena\OneDrive\Documents\Apache spark prjects\cricket-analytics"
..\.venv\Scripts\Activate.ps1
```

Run the pipeline:
```powershell
python main.py
```

Keep the Spark Web UI (`http://localhost:4040`) open after completion:
```powershell
python main.py --keep-ui
```

Run unit tests:
```powershell
pytest -v
```

## Screenshots

### 1. Player Batting Leaderboard (Window Ranking)
![Player Batting Leaderboard](screenshots/01_player_leaderboard.jpg)

### 2. Team Summary (Spark SQL) & Pipeline Output
![Team Summary Output](screenshots/02_team_summary_output.png)

### 3. Unit Tests (`pytest -v`)
![Pytest Results](screenshots/03_pytest_results.jpg)

### 4. Spark Web UI Dashboard (`localhost:4040`)
#### Completed Jobs
![Spark UI Jobs](screenshots/04_spark_ui_jobs.jpg)

#### Stage DAG Visualization
![Spark UI DAG](screenshots/05_spark_ui_dag.png)

#### SQL / DataFrame Queries
![Spark UI SQL](screenshots/06_spark_ui_sql.jpg)
