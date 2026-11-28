# Apache Spark — From Fundamentals to Databricks Certification

![Apache Spark](https://img.shields.io/badge/Apache%20Spark-4.x-E25A1C?logo=apachespark&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-Python%203.11-3776AB?logo=python&logoColor=white)
![Databricks](https://img.shields.io/badge/Goal-Databricks%20Certified%20Spark%20Developer-FF3621?logo=databricks&logoColor=white)
![Status](https://img.shields.io/badge/status-in%20progress-yellow)

A hands-on learning repository documenting my journey with **Apache Spark (PySpark)**, from the execution model to Spark SQL and production tuning, as preparation for the **Databricks Certified Associate Developer for Apache Spark** exam.

Every lab here was run, debugged and annotated by me. The goal is not only to get working code, but to understand *why* Spark behaves the way it does: how a line of Python becomes jobs, stages and tasks distributed across a cluster.

---

## Table of contents

- [About me](#about-me)
- [What this repository covers](#what-this-repository-covers)
- [Repository structure](#repository-structure)
- [Labs](#labs)
- [Key concepts learned](#key-concepts-learned)
- [Spark cheat sheet](#spark-cheat-sheet)
- [Environments](#environments)
- [How to run the labs](#how-to-run-the-labs)
- [Certification roadmap](#certification-roadmap)
- [Resources](#resources)

---

## About me

Computer science engineer (ENSPY, Université de Yaoundé I), currently in the **MSc Data Engineering & Cloud Computing** at Aivancity Paris. Previously Data Tester on the Big Data team at Orange Cameroun, working with Hadoop, Hive, Spark, NiFi and Airflow on OpenShift.

---

## What this repository covers

| Area | Topics |
|---|---|
| Spark architecture | Driver, executors, cluster manager, `SparkSession` vs `SparkContext`, local vs standalone cluster, deploy modes, Spark Connect |
| Execution model | Transformations vs actions, lazy evaluation, lineage graph, jobs → stages → tasks, narrow vs wide transformations |
| RDD API | `map`, `flatMap`, `filter`, `reduce`, `reduceByKey`, `mapValues`, `sortBy`, partitions, `glom` |
| Shuffle internals | Hash partitioning, shuffle files, skipped stages, data skew, salting |
| DataFrame API | Schemas (`StructType`), reading CSV/JSON, select/filter/withColumn, groupBy/agg, joins, unions, deduplication |
| Spark SQL | Temporary views, parameterized queries, Catalyst plans with `explain()` |
| Spark 4 features | SQL pipe syntax `\|>`, `VARIANT` type, ANSI mode enabled by default, `try_cast` |
| Storage formats | CSV vs Parquet, schema preservation, small-file overhead |

---

## Repository structure

```
.
├── TP0bis-spark-docker/      # Standalone Spark cluster with Docker (1 master, 2 workers, history server)
│   ├── docker-compose.yml
│   ├── Dockerfile
│   └── travail/              # Scripts mounted into the cluster at /travail
├── TP1-rdd-basics/           # First RDD jobs: parallelize, reduce, lineage, word count, top-N words
├── TP2-spark-sql/            # RDD vs DataFrame vs SQL, Catalyst plans, Spark 4 features, exercises
├── TP3-lab-colab/            # From Spark Core to DataFrames on Google Colab (cars.csv dataset)
├── notes/                    # Concept notes and certification revision
└── README.md
```

> The structure grows as I complete new labs.

---

## Labs

### TP0bis — Running a Spark cluster with Docker
- Standalone cluster: `spark-master`, `spark-worker-1`, `spark-worker-2`, `spark-history`.
- Submitting jobs with `spark-submit --master spark://spark-master:7077`.
- Volume mounts: why every worker needs access to the input files.
- Troubleshooting Docker Desktop on Windows (WSL2 engine errors).

### TP1 — RDD fundamentals
- Parallelized collections and partitions.
- Lazy evaluation in practice: transformations return instantly, actions trigger the work.
- Reading the lineage with `toDebugString()`.
- Word count and top-N words with `flatMap → map → reduceByKey → top`.

### TP2 — Spark SQL with PySpark 4
- The same aggregation (total sales per city) written three ways: **RDD**, **DataFrame** and **SQL**.
- Explicit schemas, CSV and JSON ingestion, temporary views.
- Comparing `explain()` plans: the DataFrame API and SQL produce **identical physical plans** because both go through Catalyst.
- Spark 4: pipe syntax, `VARIANT` with `parse_json` / `variant_get`, ANSI mode.
- Exercises: sales per category, average basket per payment method, monthly sales, top category per city with `ROW_NUMBER()`, Parquet vs CSV size comparison.

### TP3 — From Spark Core to DataFrames (Google Colab)
Dataset: `cars.csv`, 406 cars from 1970–1982.
- **Part 1:** Installing Java 17 and PySpark 4.2.1 on Colab, `defaultParallelism`, measuring lazy evaluation.
- **Part 2:** RDD operations and analysis of `cars.csv` line by line (filters by origin, counts and average weight per origin).
- **Part 3:** Loading DataFrames, `inferSchema` pitfalls (`Weight` inferred as `decimal(4,0)`), explicit schemas, and why a wrong type silently produces `NULL`s.
- **Part 4:** Column and row operations, `dropDuplicates` vs `distinct`, aggregations, `union` vs `unionByName`.

---

## Key concepts learned

### 1. How a Spark program executes

```
Action  ──►  1 Job  ──►  N Stages (split at each shuffle)  ──►  Tasks (1 per partition)
```

- **Transformation** (`map`, `filter`, `groupBy`, `withColumn`…) returns a new RDD/DataFrame and computes nothing.
- **Action** (`count`, `collect`, `show`, `take`, `reduce`, `write`…) returns a result and triggers a job.
- **Quick test:** if the method returns an RDD or a DataFrame, it is a transformation. Otherwise, it is an action.

### 2. Counting stages and tasks

| Rule | Example |
|---|---|
| Jobs = number of actions | `count()` + `collect()` → 2 jobs |
| Stages = wide transformations + 1 | `map → reduceByKey` → 2 stages |
| Tasks per stage = partitions in that stage | 4 partitions → 4 tasks |
| Narrow transformations are pipelined into one task | `flatMap → map → filter` = a single pass per partition |
| Tasks running at once = available cores | 100 tasks on 20 cores → 5 waves |

### 3. The shuffle

- Each key is sent to `hash(key) % numPartitions`. The function is deterministic, so every occurrence of a key lands in the **same partition** without any coordination between tasks.
- Map-side tasks write **shuffle files** (one bucket per output partition). Reduce-side tasks fetch their bucket from every map task.
- When a later action reuses the same shuffle, Spark shows the map stage as **skipped**.
- `reduceByKey` combines values **before** the shuffle. `groupByKey` sends every value over the network, so prefer `reduceByKey`.

### 4. Data skew and salting

When one key dominates, a single task does most of the work. **Salting** splits the hot key (`key → key_0, key_1, key_2`), aggregates in two passes, then strips the salt. This matters most for `groupByKey` and joins, where no partial aggregation is possible.

### 5. DataFrames, SQL and Catalyst

- The DataFrame API and Spark SQL are two syntaxes for the same engine. Both become a logical plan, are optimized by **Catalyst**, and run the same physical plan.
- Catalyst applies **column pruning** (reads only the needed columns) and **partial aggregation** before the shuffle.
- Python lambdas on RDDs are opaque to Catalyst and pay a JVM ↔ Python round trip, which is why DataFrames are usually much faster.

### 6. Common pitfalls I hit, and the fixes

| Problem | Cause | Fix |
|---|---|---|
| `Input path does not exist` | Relative path resolved from the wrong working directory | Check `os.getcwd()` or use an absolute path |
| `TypeError: 'RDD' object is not iterable` | Passing an RDD to `sc.parallelize()` | `parallelize` takes a Python collection |
| `TABLE_OR_VIEW_NOT_FOUND` | The temp view was never created in this session | Run `createOrReplaceTempView` first |
| `'PipelinedRDD' object has no attribute 'explain'` | `explain()` only exists on DataFrames | Use `rdd.toDebugString()` |
| Dot notation fails with lowercase names | `df.car` needs the exact column name | Use `col("car")` |
| `union` gives wrong columns | Columns are matched by position | Use `unionByName` |
| Column silently becomes `NULL` | Schema type mismatch in `PERMISSIVE` mode | Check the schema, or use `mode=FAILFAST` |

---

## Spark cheat sheet

```python
# Session
from pyspark.sql import SparkSession, functions as F
spark = SparkSession.builder.master("local[*]").appName("app").getOrCreate()
sc = spark.sparkContext

# RDD word count
counts = (sc.textFile("file.txt")
            .flatMap(lambda line: line.lower().split())
            .map(lambda w: (w, 1))
            .reduceByKey(lambda a, b: a + b))

# DataFrame with an explicit schema
df = spark.read.csv("cars.csv", header=True, sep=";",
                    schema="Car STRING, MPG DOUBLE, Cylinders INT, Displacement DOUBLE, "
                           "Horsepower DOUBLE, Weight DOUBLE, Acceleration DOUBLE, "
                           "Model INT, Origin STRING")

# Aggregation
(df.filter(F.col("MPG") != 0)
   .groupBy("Origin")
   .agg(F.count("*").alias("nb"), F.round(F.avg("MPG"), 1).alias("mpg_avg"))
   .orderBy(F.desc("mpg_avg"))
   .show())

# SQL
df.createOrReplaceTempView("cars")
spark.sql("SELECT Origin, COUNT(*) AS nb FROM cars GROUP BY Origin").show()

# Inspect execution
df.explain(mode="formatted")              # DataFrame physical plan
print(counts.toDebugString().decode())    # RDD lineage
print(sc.parallelize(range(20), 4).glom().collect())   # content of each partition
```

---

## Environments

| Environment | Used for | Notes |
|---|---|---|
| **Docker** (Spark standalone) | Real multi-worker cluster | 1 master, 2 workers, history server |
| **Windows** (local PySpark) | Jupyter notebooks for TP2 | Requires Java 17+ and `winutils.exe` / `hadoop.dll` to write files |
| **Google Colab** | TP3 | Java 17 and PySpark 4.2.1 installed in the notebook |

---

## How to run the labs

**Google Colab (TP3)**
1. Open the notebook in Colab (File → Open notebook → GitHub).
2. Run the first cell: it installs Java 17 and PySpark, and creates the `SparkSession`.
3. Run the cells in order. The dataset is downloaded with `wget`.

**Local (Windows / Linux / macOS)**
```bash
pip install "pyspark>=4.0,<5" jupyter
java -version        # must be 17 or 21
jupyter notebook
```

**Docker cluster (TP0bis)**
```bash
cd TP0bis-spark-docker
docker compose up -d
docker exec -w /travail spark-master spark-submit --master spark://spark-master:7077 partie1_rdd.py
```

---

## Certification roadmap

Target: **Databricks Certified Associate Developer for Apache Spark**

- [x] Spark architecture: driver, executors, cluster manager, deploy modes
- [x] Execution model: lazy evaluation, jobs, stages, tasks
- [x] RDD transformations and actions
- [x] Shuffle, hash partitioning, skew and salting
- [x] DataFrame basics: schemas, select, filter, withColumn
- [x] Aggregations, unions, deduplication
- [x] Spark SQL and Catalyst plans
- [ ] String, number and date functions
- [ ] Joins (inner, left, anti, semi, broadcast)
- [ ] UDFs vs built-in functions
- [ ] Partitioning: `repartition` vs `coalesce`, `spark.sql.shuffle.partitions`
- [ ] Caching and persistence levels
- [ ] Adaptive Query Execution
- [ ] Structured Streaming basics
- [ ] Pandas API on Spark
- [ ] Practice exams

---

## Resources

- [Apache Spark documentation](https://spark.apache.org/docs/latest/)
- [PySpark API reference](https://spark.apache.org/docs/latest/api/python/index.html)
- [Spark SQL, DataFrames and Datasets Guide](https://spark.apache.org/docs/latest/sql-programming-guide.html)
- [Databricks certifications](https://www.databricks.com/learn/certification)
- [Databricks Free Edition](https://www.databricks.com/learn/free-edition)

---

*This repository is a personal learning log. Feedback and suggestions are welcome through issues.*
