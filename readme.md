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