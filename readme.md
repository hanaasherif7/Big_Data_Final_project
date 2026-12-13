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

## 7. Phase 3A: Hadoop Streaming MapReduce

The Hadoop Streaming job counts cleaned NYC 311 requests by `(Borough, Complaint Type)`. The Python mapper reads the CSV line by line, skips the header and rows with an empty key field, and emits a count of `1`. The combiner performs local partial sums before shuffle; the reducer sums each composite key and writes tab-separated `Borough`, `Complaint Type`, and `count` columns.

The same mapper, combiner, and reducer were run on the full cleaned CSV and the nested 25% and 50% samples. All jobs completed successfully. The sum of output counts matches the number of data records in each input.

| Input | Map output records | Reduce output groups | Sum of output counts |
|---|---:|---:|---:|
| 25% (`nyc311_25pct.csv`) | 90,296 | 100 | 90,296 |
| 50% (`nyc311_50pct.csv`) | 180,591 | 101 | 180,591 |
| Full (`nyc311_clean.csv`) | 361,181 | 101 | 361,181 |

The 25% sample contains 100 groups while the larger inputs contain 101; this is expected for a sample because one borough/complaint-type combination is absent from that subset. In the full-data run, the combiner reduced 361,181 map records to 202 intermediate records before the reducer.

The execution copy contained 361,181 data rows. The Phase 2 summary elsewhere in the project README lists 361,180 rows, so reconcile this one-row difference before final submission.

Files in this directory:

- `mapper.py`, `combiner.py`, `reducer.py`: Hadoop Streaming scripts.
- `hadoop_streaming_run4.log`, `hadoop_25pct.log`, `hadoop_50pct.log`: successful Hadoop job logs.
- `hadoop_result.tsv`, `hadoop_25pct_result.tsv`, `hadoop_50pct_result.tsv`: downloaded reducer outputs.
- `local_result.tsv`: local pipeline output used to check the full-data Hadoop result.
- `windows_commands.md`: Windows CMD setup, upload, execution, and retrieval commands.

The full-data Hadoop output was compared with the local result: both contain 101 groups and total 361,181 requests, with no differences. Phase 3B uses the same analytical task for the Pandas and PySpark comparisons.

## 8. Phase 4: Machine Learning (PySpark MLlib)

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
- **Input:** `/user/bda_project/processed/nyc311_clean.csv` on HDFS. **Output:** `/user/bda_project/output/complaint_counts_run4`.

```bash
hadoop jar C:\hadoop\share\hadoop\tools\lib\hadoop-streaming-3.3.6.jar ^
  -files "phase3a_mapreduce/mapper.py,phase3a_mapreduce/combiner.py,phase3a_mapreduce/reducer.py" ^
  -input /user/bda_project/processed/nyc311_clean.csv ^
  -output /user/bda_project/output/complaint_counts_run4 ^
  -mapper "python mapper.py" -combiner "python combiner.py" -reducer "python reducer.py"
```

**Job result (from the log):** 2 map tasks, 1 reduce task, wall-clock **45.77 s**. The Combiner reduced 361,181 map-output records to 202 before the shuffle (6,367 bytes shuffled); 101 groups written.

### 8.2 Phase 3B: Performance Comparison & Scalability

**Methods:** Pandas, Hadoop MapReduce, PySpark RDD (`sc.textFile` → `flatMap` → `reduceByKey`), PySpark DataFrame (`read.csv` → `filter` → `groupBy().count()`).

**Method.**
- Inputs of 25%, 50% and 100% of the data, built by nested systematic sampling of the file lines (every 4th, every 2nd, all lines).
- Every timing includes reading the file. Pandas and Spark: 1 warm-up run, then the median of 3 runs. MapReduce: wall-clock of the job from its log.
- Correctness: every method is compared with the MapReduce output at 100%, and with Pandas at 25%/50% (no MapReduce run at those sizes).

**Correctness:** at 100%, Pandas, RDDs and DataFrames all match the MapReduce output exactly (101 groups, 361,181 records, 0 mismatches).

**Execution time (seconds, median of 3):**

| Size | Records | Pandas | Hadoop MapReduce | PySpark RDD | PySpark DataFrame |
| :--- | ---: | ---: | ---: | ---: | ---: |
| 25% | 90,296 | **0.21** | n/a | 4.52 | 0.62 |
| 50% | 180,591 | **0.43** | n/a | 4.48 | 0.55 |
| 100% | 361,181 | 0.86 | 45.77 | 4.98 | **0.70** |

![Performance comparison](results/performance_comparison.png)

**Key findings:**
- **MapReduce is the slowest (45.77 s)** because of fixed cost, not computation: ~15 s before the map tasks start, a Python process per task and intermediate files. The job's CPU time was only 8.7 s.
- **DataFrames are 7.1× faster than RDDs** at 100% (Catalyst optimizer, native JVM CSV parsing, partial aggregation; the RDD version parses every line in Python).
- **Pandas is fastest at 25% and 50%**, but its time grows linearly (×4.10 for 4× data), while DataFrames are almost flat (×1.13) and overtake it at 100%.
- The 69 MB dataset is still dominated by start-up overhead, so Spark's advantage on much larger data was not measured.

**Limitations:** small dataset; MapReduce was run once and only on 100% (its time includes YARN start-up, the others are timed inside the notebook); single machine (Spark `local[*]`); 25% and 50% are systematic samples (the 25% sample has 100 groups instead of 101).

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
