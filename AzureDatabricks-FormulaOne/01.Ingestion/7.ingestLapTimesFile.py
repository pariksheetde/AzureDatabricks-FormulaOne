# Databricks notebook source
# DBTITLE 1,Run configuration file for notebook.
# MAGIC %run "../09.Includes/1.config"

# COMMAND ----------

# MAGIC %md
# MAGIC #### PASS THE PARAMETER FOR THE FILE NAME

# COMMAND ----------

# DBTITLE 1,Widget input for data source
dbutils.widgets.text("p_data_source", "")
v_data_source = dbutils.widgets.get("p_data_source")
print(v_data_source)

# COMMAND ----------

# MAGIC %md
# MAGIC #### DEFINE SCHEMA FOR LAP_TIMES DIRECTORY

# COMMAND ----------

# DBTITLE 1,Define Spark schema for race laps data
from pyspark.sql.types import StructField, StructType, StringType, IntegerType, FloatType, DoubleType

laps_schema = StructType(fields = 
 [
  StructField("raceId", IntegerType(), True),
  StructField("driverId", IntegerType(), True),
  StructField("lap", IntegerType(), True),
  StructField("position", IntegerType(), True),
  StructField("time", StringType(), True),
  StructField("milliseconds", IntegerType(), True)
])

# COMMAND ----------

# MAGIC %md
# MAGIC #### INGEST LAP_TIMES DIRECTORY

# COMMAND ----------

# DBTITLE 1,Load and Display Lap Times Data
lap_times_df = spark.read \
.schema(laps_schema) \
.csv(f"{raw_path}/lap_times/lap_times_*")

display(lap_times_df)
lap_times_df.printSchema()
print(f"NUMBER OF RECORDS TO BE PROCESSED: {lap_times_df.count()}")

print(raw_path)

# COMMAND ----------

# MAGIC %md
# MAGIC #### RENAME THE COLUMNS AS REQUIRED

# COMMAND ----------

# DBTITLE 1,Untitled 10/26/2021 14:30
# MAGIC %run "../09.Includes/2.functions"

# COMMAND ----------

# DBTITLE 1,Rename columns and add file metadata in Lap Times data.
from pyspark.sql.functions import col, current_timestamp, lit, concat, input_file_name

lap_times_renamed_df = ingest_dtm(lap_times_df) \
.withColumnRenamed("driverId", "driver_id") \
.withColumnRenamed("raceId", "race_id") \
.withColumn("source_file_name", col('_metadata.file_path')) \
.withColumn("file_name", lit(v_data_source))

display(lap_times_renamed_df)

# COMMAND ----------

# MAGIC %md
# MAGIC #### WRITE DATA TO DATALAKE IN PARQUET

# COMMAND ----------

# DBTITLE 1,Save Lap Times Data as Parquet File
lap_times_renamed_df.write.mode("overwrite").parquet(f"{processed_path}/lap_times")

# COMMAND ----------

# MAGIC %md
# MAGIC #### READ THE DATA WE WROTE TO DATALAKE BACK INTO A DATAFRAME TO PROVE THE WRITE WORKED

# COMMAND ----------

# DBTITLE 1,Load and Display Lap Times Data Summary
validate_lap_times_df = spark.read \
.parquet(f"{processed_path}/lap_times")

display(validate_lap_times_df)
validate_lap_times_df.printSchema()
print(f"Number of Records Read {validate_lap_times_df.count()}")

# COMMAND ----------

# DBTITLE 1,Exit notebook with lap times load confirmation message
dbutils.notebook.exit("LAP TIMES LOADED IN PROCESSED CONTAINER")

