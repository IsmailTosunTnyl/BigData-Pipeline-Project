"""
Experiment: what does spark.sql.warehouse.dir actually control?

Isolated on purpose (its own warehouse dir + its own Derby metastore, writing
under /olist/warehouse_experiment*) so the live star layer and the running
Superset connection are left untouched. Only ONE variable changes vs. the
pipeline: the warehouse directory.

It writes the SAME rows two ways and prints the physical Location the
metastore assigns to each:
  - managed table  : saveAsTable WITHOUT a path  -> Spark decides the location
  - external table : saveAsTable WITH option("path") -> we decide the location
                     (this is exactly how processing/pipeline.py writes the
                     star tables)
"""

from pyspark.sql import SparkSession

WAREHOUSE = "hdfs://namenode:9000/olist/warehouse_experiment"
EXTERNAL_PATH = "hdfs://namenode:9000/olist/warehouse_experiment_external"

spark = (
    SparkSession.builder.appName("warehouse-dir-experiment")
    .config("spark.sql.warehouse.dir", WAREHOUSE)
    .config(
        "spark.hadoop.javax.jdo.option.ConnectionURL",
        "jdbc:derby:;databaseName=/app/metastore_experiment_db;create=true",
    )
    .enableHiveSupport()
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

print("ACTIVE spark.sql.warehouse.dir =", spark.conf.get("spark.sql.warehouse.dir"))

df = spark.range(5).selectExpr("id", "concat('row_', id) AS label")

for table in ["exp_managed", "exp_external"]:
    spark.sql(f"DROP TABLE IF EXISTS {table}")

# Managed: no path -> Spark places the data under warehouse.dir
df.write.mode("overwrite").format("parquet").saveAsTable("exp_managed")

# External: explicit path -> warehouse.dir is ignored (pipeline's star mode)
(
    df.write.mode("overwrite")
    .format("parquet")
    .option("path", EXTERNAL_PATH)
    .saveAsTable("exp_external")
)

for table in ["exp_managed", "exp_external"]:
    rows = spark.sql(f"DESCRIBE FORMATTED {table}").collect()
    info = {r["col_name"].strip(): r["data_type"].strip() for r in rows if r["col_name"].strip()}
    print(f"{table:13} | Type={info.get('Type'):9} | Location={info.get('Location')}")

spark.stop()
