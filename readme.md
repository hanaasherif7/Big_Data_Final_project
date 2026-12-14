# NYC 311 Service Requests — Big Data Analytics Project

**Deadline:** Monday, December 14, 2026 at 11:59 PM

## 1. Problem Overview

New York City receives hundreds of thousands of non-emergency 311 service requests every year handled by the NYPD (noise, blocked driveways, illegal parking, etc.). This project analyzes these large-scale records using Hadoop HDFS, MapReduce, and Apache Spark to identify recurring bottlenecks, measure resolution times, and support data-driven municipal resource allocation.

## 2. Dataset

- **Name:** 311 service requests NYC (NYPD Complaints from 2010)
- **Source:** [Kaggle Dataset](https://www.kaggle.com/datasets/pablomonleon/311-service-requests-nyc)
- **Size:** 224.6 MB uncompressed CSV (`364,558` rows × `53` columns)
- **Note:** Due to GitHub's 100 MB file limit, the raw CSV is **not** stored in this repository. Download it from Kaggle (or the team's shared Google Drive) and place it locally in a `data/` folder.

## 3. Analytical Questions

1. **Complaint Distribution:** Which NYPD 311 complaint types occur most frequently, and how do they vary across NYC's five boroughs?
2. **Resolution Efficiency:** What is the average and median closing time by complaint type and borough, and where do the longest delays occur?
3. **Temporal Patterns:** Which hours of the day, days of the week, and seasons experience peak complaint volume?
4. **Geographic Hotspots:** Which ZIP codes and locations generate the highest concentration of recurring complaints?
5. **Delay Predictors:** Which request attributes (complaint type, borough, time, and location type) best predict delayed resolution?

## 4. Repository Structure

```text
├── .gitignore
├── README.md
├── phase1_hdfs/
│   ├── hdfs_commands.txt       # HDFS setup & ingestion commands
│   └── (terminal screenshots)
└── notebooks/
      └── 02_cleaning_pyspark.ipynb   # Phase 2A: cleaning & feature engineering
      └── 04_ml_delay_prediction.ipynb # Phase 4: MLlib delay prediction
```

## 5. Phase 2: Data Cleaning & Feature Engineering

**Notebook:** `notebooks/02_cleaning_pyspark.ipynb` (PySpark, local mode)

**Result:** 364,558 rows × 53 columns → **361,180 rows × 16 columns**

| Step                 | Action                                                                                         |
| :------------------- | :--------------------------------------------------------------------------------------------- |
| Column selection     | Kept 10 relevant columns (dropped empty or unrelated ones)                                     |
| Dates                | Converted `Created Date` / `Closed Date` to timestamps                                         |
| Duplicates           | Checked by `Unique Key` (0 found)                                                              |
| Standardization      | Uppercased/trimmed text, ZIP as 5-digit string                                                 |
| Invalid rows removed | 2,958 unspecified Borough, 58 missing Closed Date, 362 outliers (> 99.9th percentile, 58.89 h) |
| New features         | `closing_time_hours`, `hour`, `day_of_week`, `month`, `season`, `is_delayed` (> 5.22 h)        |

**Output:** `data/processed/nyc311_clean_spark.parquet` (not tracked by Git; copy to `/user/bda_project/processed/` on HDFS).

**Requirements to run the notebook:**

- Python 3.x with `pyspark`, `pandas`, `pyarrow`
- **Java 17 or newer** (PySpark fails or hangs on older versions such as Java 8)
- On Windows, set `JAVA_HOME` on your own machine; do not hardcode it in the notebook
- Place the raw CSV in a local `data/` folder (see Dataset section)

## 6. Quick Start for Phase 2 (PySpark without Local Hadoop)

If you do not have Hadoop installed locally, read the CSV directly with PySpark (or on Google Colab):

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("NYC311_EDA").getOrCreate()
df = spark.read.csv("311_Service_Requests_from_2010_to_Present.csv", header=True, inferSchema=True)
```

When running on the main Hadoop node, switch the path to HDFS:

```python
df = spark.read.csv("hdfs://localhost:9000/user/bda_project/raw/311_Service_Requests_from_2010_to_Present.csv", header=True, inferSchema=True)
```

## 7. Phase 4: Machine Learning (PySpark MLlib)

**Notebook:** `notebooks/04_ml_delay_prediction.ipynb`

- **Problem:** Binary classification predicting `is_delayed` (> 5.22 hours) at ticket creation time (answering Analytical Question 5).
- **Cleaning & Leakage Prevention:** Dropped remaining nulls/`NaN`s (<0.35% of rows) and excluded post-outcome columns (`Closed Date`, `closing_time_hours`).
- **Feature Engineering:** Backward-looking rolling workload congestion (`borough_vol_1h`, `borough_vol_3h`, `zip_vol_3h`), cyclical time encodings (`hour_sin/cos`, `month_sin/cos`), and 5-fold Out-of-Fold smoothed Target & Frequency Encoding for `Incident Zip`, `Descriptor`, and `Complaint Type`.
- **Models & Evaluation:** Compared `LogisticRegression`, `RandomForestClassifier`, and `GBTClassifier` (`maxIter=80–100`, `stepSize=0.05`) using `ROC-AUC`, `PR-AUC`, `Class-1 F1`, `Recall`, `Balanced Accuracy`, validation-driven threshold tuning, and a temporal split check (Jan–Oct → Nov–Dec).

## 8. Phase 3: Distributed Processing & Performance Evaluation

**Task (same for every method):** count complaints per **(Borough, Complaint Type)** on the cleaned dataset (361,181 data lines, 69.1 MB CSV, 101 result groups). Rows with an empty Borough or Complaint Type are dropped by every method.

**Code:**
- `phase3a_mapreduce/` : Hadoop Streaming job (`mapper.py`, `combiner.py`, `reducer.py`), its terminal log and its output.
- `notebooks/phase3b_performance_comparison.ipynb` : Pandas, PySpark RDD and PySpark DataFrame versions, correctness check, timing and charts (Phase 3B).
- `results/` : everything the Phase 3B notebook produces (see below).

### 8.1 Phase 3A: Hadoop MapReduce (Hadoop Streaming + Python)

- **Mapper** reads the CSV line by line, skips the header, and emits `(Borough, Complaint Type) → 1`.
- **Combiner** sums the counts locally on each map task before the shuffle.
- **Reducer** sums the counts for each key and writes `Borough<TAB>Complaint Type<TAB>count`.
- **Input (100%):** `/user/bda_project/processed/nyc311_clean.csv` on HDFS, output `/user/bda_project/output/complaint_counts_run4`. The 25% and 50% runs use `nyc311_25pct.csv` / `nyc311_50pct.csv` with outputs `complaint_counts_25pct` / `complaint_counts_50pct`.

```bash
hadoop jar C:\hadoop\share\hadoop\tools\lib\hadoop-streaming-3.3.6.jar ^
  -files "phase3a_mapreduce/mapper.py,phase3a_mapreduce/combiner.py,phase3a_mapreduce/reducer.py" ^
  -input /user/bda_project/processed/nyc311_clean.csv ^
  -output /user/bda_project/output/complaint_counts_run4 ^
  -mapper "python mapper.py" -combiner "python combiner.py" -reducer "python reducer.py"
```

**Job results (from the logs):** 2 map tasks and 1 reduce task in every run. Wall-clock: **44.43 s** (25%), **40.70 s** (50%), **45.77 s** (100%). The Combiner reduced the map output (90,296 / 180,591 / 361,181 records) to 195 / 202 / 202 records before the shuffle.

### 8.2 Phase 3B: Performance Comparison & Scalability

**Methods:** Pandas, Hadoop MapReduce, PySpark RDD (`sc.textFile` → `flatMap` → `reduceByKey`), PySpark DataFrame (`read.csv` → `filter` → `groupBy().count()`).

**Method.**
- Inputs of 25%, 50% and 100% of the data, built by nested systematic sampling of the file lines (every 4th, every 2nd, all lines).
- Every timing includes reading the file. Pandas and Spark: 1 warm-up run, then the median of 3 runs. MapReduce: wall-clock of the job from its log.
- Correctness: every method is compared with the MapReduce output at 100%, and with Pandas at 25%/50% (no MapReduce run at those sizes).

**Correctness:** at all three sizes, Pandas, RDDs and DataFrames match the MapReduce output exactly (0 mismatches; 101 groups and 361,181 records at 100%).

**Execution time (seconds, median of 3; MapReduce = 1 run):**

| Size | Records | Pandas | Hadoop MapReduce | PySpark RDD | PySpark DataFrame |
| :--- | ---: | ---: | ---: | ---: | ---: |
| 25% | 90,296 | **0.23** | 44.43 | 3.69 | 0.28 |
| 50% | 180,591 | 0.39 | 40.70 | 3.96 | **0.38** |
| 100% | 361,181 | 0.83 | 45.77 | 4.91 | **0.58** |

Time growth 25% → 100%: Pandas ×3.61, DataFrame ×2.07, RDD ×1.33, MapReduce ×1.03.

![Performance comparison](results/performance_comparison.png)

**Key findings:**
- **MapReduce is the slowest (40-46 s) and almost independent of data size (×1.03)**: its time is a fixed cost (about 12-15 s before the map tasks start, ~7.5 s reduce, a Python process per task). The job's CPU time was only 6-9 s.
- **DataFrames are 8.5× faster than RDDs** at 100% (Catalyst optimizer, native JVM CSV parsing, partial aggregation; the RDD version parses every line in Python).
- **Pandas is fastest at 25% and tied with DataFrames at 50%**; its time grows almost linearly (×3.61), and DataFrames overtake it at 100% (0.58 s vs 0.83 s).
- The 69 MB dataset is still dominated by start-up overhead, so the advantage of MapReduce/Spark on much larger data was not measured.

**Limitations:** small dataset; MapReduce was run once per size (the 25%/50% jobs ran in a different session from the 100% job) and its time includes YARN start-up, while the others are timed inside the notebook; single machine (Spark `local[*]`); 25% and 50% are systematic samples (the 25% sample has 100 groups instead of 101).

### 8.3 Outputs of Phase 3B (`results/`)

| File | Content |
| :--- | :--- |
| `comparison_table.csv` | Final timing table |
| `benchmark_raw.csv` | Median / min / max per method and size |
| `correctness_check.csv` | Correctness check for every method and size |
| `performance_comparison.png` | Bar chart and scalability line chart |
| `phase3b_run.log` | Summary log of the run |
| `hadoop_logs/` | MapReduce log and output used for the comparison |

### 8.4 How to run Phase 3B

- Python 3.10, `pyspark==3.5.1`, `pandas`, `pyarrow`, `matplotlib`. PySpark 3.5.1 works with Java 8 (Java 17 is needed for PySpark 4.x).
- On Windows, `JAVA_HOME` must be the Java folder itself (for example `C:\JAVA\jdk-1.8`, without `\bin`).
- Open the repository folder in VS Code, set the paths in the first (Config) cell, and run all cells in order. The `results/` folder is created automatically.
- Sample files are written to `data/samples/` (add it to `.gitignore`).
