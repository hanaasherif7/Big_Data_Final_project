# NYC 311 Service Requests — Big Data Analytics Project

**Deadline:** Monday, December 14, 2026 at 11:59 PM  

## 1. Problem Overview
New York City receives hundreds of thousands of non-emergency 311 service requests every year handled by the NYPD (noise, blocked driveways, illegal parking, etc.). This project analyzes these large-scale records using Hadoop HDFS, MapReduce, and Apache Spark to identify recurring bottlenecks, measure resolution times, and support data-driven municipal resource allocation.

## 2. Dataset
- **Name:** 311 service requests NYC (NYPD Complaints from 2010)
- **Source:** [Kaggle Dataset](https://www.kaggle.com/datasets/pablomonleon/311-service-requests-nyc)
- **Size:** 224.6 MB uncompressed CSV (`364,558` rows × `53` columns)
- **Note:** Due to GitHub's 100 MB file limit, the raw CSV is **not** stored in this repository. Download it from Kaggle (or the team's shared Google Drive) and place it locally in your working folder.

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
└── phase1_hdfs/
    ├── hdfs_commands.txt       # HDFS setup & ingestion commands
    └── (add terminal screenshots here)
```

## 5. Quick Start for Phase 2 (PySpark without Local Hadoop)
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
