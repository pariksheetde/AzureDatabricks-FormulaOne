# Databricks notebook source
# DBTITLE 1,Load Configuration Settings from External Script
# MAGIC %run "../09.Includes/1.config"

# COMMAND ----------

# MAGIC %md
# MAGIC #### PASS THE PARAMETER FOR THE FILE NAME

# COMMAND ----------

# DBTITLE 1,Set Parameter for Data Source Input Widget
dbutils.widgets.text("p_data_source", "results")
v_data_source = dbutils.widgets.get("p_data_source")

# COMMAND ----------

# MAGIC %md
# MAGIC #### PASS THE PARAMETER FOR THE FILE DATE

# COMMAND ----------

# DBTITLE 1,Set and Retrieve File Date Widget Parameter
dbutils.widgets.text("p_file_date", "")
v_file_date = dbutils.widgets.get("p_file_date")

# COMMAND ----------

# DBTITLE 1,Define File Date Parameter for Data Processing
v_file_date

# COMMAND ----------

# MAGIC %md
# MAGIC #### DEFINE SCHEMA FOR results.json FILE

# COMMAND ----------

# DBTITLE 1,Define Results Data Schema with Spark StructType
from pyspark.sql.types import StructField, StructType, StringType, IntegerType, FloatType, DoubleType, DateType

results_schema = StructType(fields = 
 [
  StructField("constructorId", IntegerType(), True),
  StructField("driverId", IntegerType(), True),
  StructField("fastestLap", IntegerType(), True),
  StructField("fastestLapSpeed", FloatType(), True),
  StructField("fastestLapTime", StringType(), True),
  StructField("grid", IntegerType(), True),
  StructField("laps", IntegerType(), True),
  StructField("milliseconds", IntegerType(), True),
  StructField("number", IntegerType(), True),
  StructField("points", FloatType(), True),
  StructField("position", IntegerType(), True),
  StructField("positionOrder", IntegerType(), True),
  StructField("positionText", StringType(), True),
  StructField("raceId", IntegerType(), True),
  StructField("rank", IntegerType(), True),
  StructField("resultId", IntegerType(), True),
  StructField("statusId", StringType(), True),
  StructField("time", StringType(), True)
])

# COMMAND ----------

# MAGIC %md
# MAGIC #### READ results.json FILE

# COMMAND ----------

# DBTITLE 1,Display Raw Data File Path Variable
print(raw_path)

# COMMAND ----------

# DBTITLE 1,Load and Display Results Data with Schema and Record Co ...
results_df = spark.read \
.schema(results_schema) \
.json(f"{raw_path}/incremental/{v_file_date}/results.json")

# display(results_df)
results_df.printSchema()
print(f"Number of Records Read {results_df.count()}")

print(raw_path)

# COMMAND ----------

# DBTITLE 1,Import Utility Functions from Shared Script
# MAGIC %run "../09.Includes/2.functions"

# COMMAND ----------

# MAGIC %md
# MAGIC #### RENAME THE COLUMNS AS REQUIRED

# COMMAND ----------

# DBTITLE 1,Rename Columns and Add Metadata to Results DataFrame
from pyspark.sql.functions import col, current_timestamp, lit, concat

results_renamed_df = ingest_dtm(results_df) \
.withColumnRenamed("resultId", "result_id") \
.withColumnRenamed("raceId", "race_id") \
.withColumnRenamed("driverId", "driver_id") \
.withColumnRenamed("constructorId", "constructor_id") \
.withColumnRenamed("positionText", "position_text") \
.withColumnRenamed("positionOrder", "position_order") \
.withColumnRenamed("fastestLap", "fastest_lap") \
.withColumnRenamed("fastestLapSpeed", "fastest_lap_speed") \
.withColumnRenamed("fastestLapTime", "fastest_lap_time") \
.withColumn("file_name", lit(v_data_source)) \
.withColumn("file_date", lit(v_file_date)) \
.drop("statusId")

# display(results_renamed_df)

# COMMAND ----------

# MAGIC %md
# MAGIC #### SELECT THE REQUIRED COLUMNS

# COMMAND ----------

# DBTITLE 1,Select and Display Final Results Data Columns
results_final_df = results_renamed_df.select(col("constructor_id"), col("driver_id"), col("fastest_lap"), col("fastest_lap_speed"), col("fastest_lap_time"),
                                            col("grid"), col("laps"), col("milliseconds"), col("number"), col("points"), col("position"),
                                            col("position_order"), col("position_text"), col("rank"), col("result_id"), col("time"), col("load_ts"),
                                            col("file_name"), col("file_date"), col("race_id"))
# display(results_final_df)

# COMMAND ----------

# MAGIC %md
# MAGIC #### DE-DUPED DATA ELIMINATION

# COMMAND ----------

# DBTITLE 1,Remove Duplicate Race and Driver Records from Results D ...
results_deduped_df = results_final_df.dropDuplicates(["race_id", "driver_id"])

# COMMAND ----------

# MAGIC %md
# MAGIC #### WRITE DATA TO DATALAKE AS PARQUET

# COMMAND ----------

# DBTITLE 1,Merge or Overwrite Results Data into Delta Table with P ...
# MAGIC %skip
# MAGIC from delta.tables import DeltaTable
# MAGIC spark.conf.set("spark.databricks.optimizer.dynamicPartitionPruning", "true")
# MAGIC
# MAGIC if (spark._jsparkSession.catalog().tableExists("f1_delta.results")):
# MAGIC   deltaTable = DeltaTable.forPath(spark, "/mnt/formula1dbdevadls/deltalake/Transformation/results")
# MAGIC   deltaTable.alias("tgt").merge(
# MAGIC     results_deduped_df.alias("src"),
# MAGIC     "tgt.result_Id = src.result_id AND tgt.race_id = src.race_id") \
# MAGIC   .whenMatchedUpdateAll() \
# MAGIC   .whenNotMatchedInsertAll() \
# MAGIC   .execute()
# MAGIC else:
# MAGIC   results_deduped_df.write.mode("overwrite").partitionBy("race_id").format("delta").saveAsTable("f1_delta.results")

# COMMAND ----------

# DBTITLE 1,Merge or Create Delta Table with Deduplicated Results D ...
from delta.tables import DeltaTable
spark.conf.set("spark.databricks.optimizer.dynamicPartitionPruning", "true")

delta_table_path = "/mnt/formula1dbdevadls/deltalake/Transformation/results"

if DeltaTable.isDeltaTable(spark, delta_table_path):
    deltaTable = DeltaTable.forPath(spark, delta_table_path)
    deltaTable.alias("tgt").merge(
        results_deduped_df.alias("src"),
        "tgt.result_Id = src.result_id AND tgt.race_id = src.race_id"
    ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
else:
    results_deduped_df.write.mode("overwrite").partitionBy("race_id").format("delta").saveAsTable("f1_delta.results")

# COMMAND ----------

# DBTITLE 1,Drop Existing Partitions for Race IDs in Incremental Re ...
# MAGIC %skip
# MAGIC for race_id_list in results_final_df.select("race_id").distinct().collect():
# MAGIC   if (spark._jsparkSession.catalog().tableExists("f1_delta.results")):
# MAGIC     spark.sql(f"ALTER TABLE f1_incremental.results DROP IF EXISTS PARTITION (race_id = {race_id_list.race_id})")

# COMMAND ----------

# DBTITLE 1,Append Partitioned Results Data to Incremental Parquet  ...
# results_final_df.write.mode("append").partitionBy("race_id").parquet(f"{incremental_path}/results")

# COMMAND ----------

# MAGIC %md
# MAGIC #### READ THE DATA WE WROTE TO DATALAKE BACK INTO A DATAFRAME TO PROVE THE WRITE WORKED

# COMMAND ----------

# DBTITLE 1,Load and Inspect Incremental Results Dataframe
# MAGIC %skip
# MAGIC validate_drivers_df = spark.read \
# MAGIC .parquet(f"{incremental_path}/results")
# MAGIC
# MAGIC display(validate_drivers_df)
# MAGIC validate_drivers_df.printSchema()
# MAGIC print(f"Number of Records Read {validate_drivers_df.count()}")

# COMMAND ----------

# MAGIC %md
# MAGIC #### INCREMENTAL LOAD USING APPEND()

# COMMAND ----------

# DBTITLE 1,Count Total Records in Results Table Using SQL Query
# %sql
# SELECT COUNT(*) AS CNT FROM f1_delta.results;

# COMMAND ----------

# DBTITLE 1,Count of Results Grouped by Race ID in Descending Order
# MAGIC %sql
# MAGIC SELECT 
# MAGIC   race_id, count(race_id) as cnt 
# MAGIC   FROM f1_delta.results
# MAGIC   GROUP BY race_id
# MAGIC   ORDER BY race_id DESC;

# COMMAND ----------

# DBTITLE 1,Aggregate Results Count Grouped by File Date
# MAGIC %sql
# MAGIC SELECT 
# MAGIC file_date, 
# MAGIC COUNT(*) as CNT
# MAGIC FROM f1_delta.results
# MAGIC GROUP BY 1;

# COMMAND ----------

# DBTITLE 1,Send Success Status for Incremental Results Load
dbutils.notebook.exit("INCREMENTAL LOAD FOR RESULTS HAS BEEN LOADED SUCCESSFULLY")

