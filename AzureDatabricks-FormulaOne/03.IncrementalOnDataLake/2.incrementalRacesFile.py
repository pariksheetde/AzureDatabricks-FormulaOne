# Databricks notebook source
# DBTITLE 1,Execute Configuration Setup Script
# MAGIC %run "../09.Includes/1.config"

# COMMAND ----------

# MAGIC %md
# MAGIC #### PASS THE PARAMETER FOR THE FILE NAME

# COMMAND ----------

# DBTITLE 1,Set and Retrieve Data Source Parameter Widget
dbutils.widgets.text("p_data_source", "")
v_data_source = dbutils.widgets.get("p_data_source")

# COMMAND ----------

# MAGIC %md
# MAGIC #### PASS THE PARAMETER FOR THE FILE DATE

# COMMAND ----------

# DBTITLE 1,Set Widget and Retrieve File Date Parameter
dbutils.widgets.text("p_file_date", "2021-04-18")
v_file_date = dbutils.widgets.get("p_file_date")

# COMMAND ----------

# MAGIC %md
# MAGIC #### DEFINE SCHEMA FOR races.csv FILE

# COMMAND ----------

# DBTITLE 1,Define Schema for Races Data Structure
from pyspark.sql.types import StructField, StructType, StringType, IntegerType, FloatType, DoubleType, DateType

races_schema = StructType(fields = 
 [
  StructField("race_id", IntegerType(), True),
  StructField("year", IntegerType(), True),
  StructField("round", IntegerType(), True),
  StructField("circuitid", IntegerType(), True),
  StructField("name", StringType(), True),
  StructField("date", DateType(), True),
  StructField("time", StringType(), True),
  StructField("url", StringType(), True)
])

# COMMAND ----------

# MAGIC %md
# MAGIC #### INGEST races.csv FILE

# COMMAND ----------

# DBTITLE 1,Load and Inspect Races Data with Schema and Record Coun ...
races_df = spark.read \
.option("header", True) \
.schema(races_schema) \
.csv(f"{raw_path}/incremental/{v_file_date}/races.csv")

# display(races_df)
races_df.printSchema()
print(f"Number of Records Read {races_df.count()}")

# COMMAND ----------

# MAGIC %md
# MAGIC #### SELECT THE COLUMNS AS REQUIRED

# COMMAND ----------

# DBTITLE 1,Select Key Columns from Races Dataframe for Analysis
from pyspark.sql.functions import col, lit
sel_races_df = races_df.select(
                                     col("race_id"), col("year"),col("round"), "circuitid", col("name"), 
                                     col("date"), col("time"), col("url")
                                    )
# display(sel_races_df)

# COMMAND ----------

# MAGIC %md
# MAGIC #### RENAME THE COLUMNS AS REQUIRED

# COMMAND ----------

# DBTITLE 1,Refine Races Dataframe Columns and Add Metadata
rename_races_df = sel_races_df.withColumnRenamed("circuitid", "circuit_id") \
.withColumnRenamed("year", "race_year") \
.drop(col("url")) \
.withColumn("file_name", lit(v_data_source)) \
.withColumn("file_date", lit(v_file_date))

# display(rename_races_df)

# COMMAND ----------

# MAGIC %md
# MAGIC #### ADD NEW COLUMNS

# COMMAND ----------

# DBTITLE 1,Run External Functions and Utilities Script
# MAGIC %run "../09.Includes/2.functions"

# COMMAND ----------

# DBTITLE 1,Create Race Timestamp Column from Date and Time Fields
# from pyspark.sql.functions import current_timestamp, lit, col, to_timestamp, concat

# races_with_timestamp_df = ingest_dtm(rename_races_df).withColumn("race_timestamp", to_timestamp(concat(col("date"), lit(' '), col("time")), 'yyyy-MM-dd HH:mm:ss')) \
# .drop("date", "time")

# display(races_with_timestamp_df)

# COMMAND ----------

# MAGIC %md
# MAGIC #### WRITE DATA TO DATALAKE AS PARQUET

# COMMAND ----------

# DBTITLE 1,Save Races Dataframe Partitioned by Race Year
# races_with_timestamp_df.write.mode("overwrite").partitionBy("race_year").parquet(f"{incremental_path}/races")

# COMMAND ----------

# MAGIC %md
# MAGIC #### READ THE DATA WE WROTE TO DATALAKE BACK INTO A DATAFRAME TO PROVE THE WRITE WORKED

# COMMAND ----------

# DBTITLE 1,Preview and Count Records in Races Dataframe
# validate_races_df = spark.read \
# .parquet(f"{incremental_path}/races")

# display(validate_races_df)
# validate_races_df.printSchema()
# print(f"Number of Records Read {validate_races_df.count()}")

# COMMAND ----------

# MAGIC %md
# MAGIC #### REPLICATE THE RACES DATA INSIDE PROCESSED DATABASE

# COMMAND ----------

# DBTITLE 1,Save Races Dataframe as Partitioned Parquet Table
rename_races_df.write.mode("overwrite").partitionBy("race_year").format("parquet").saveAsTable("f1_incremental.races")

# COMMAND ----------

# DBTITLE 1,Load Full Races Dataset from Incremental Source
# MAGIC %sql
# MAGIC SELECT *  from f1_incremental.races;

# COMMAND ----------

# DBTITLE 1,Count Total Records in Races Table
# MAGIC %sql
# MAGIC SELECT COUNT(*) as cnt FROM f1_incremental.races;

# COMMAND ----------

# DBTITLE 1,Exit Notebook Confirming Incremental Race Data Load Com ...
dbutils.notebook.exit("INCREMENTAL LOAD FOR RACES HAS BEEN LOADED SUCCESSFULLY")

