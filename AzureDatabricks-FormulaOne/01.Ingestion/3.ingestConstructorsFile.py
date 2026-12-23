# Databricks notebook source
# DBTITLE 1,Import Configuration File
# MAGIC %run "../09.Includes/1.config" 

# COMMAND ----------

# MAGIC %md
# MAGIC #### PASS THE PARAMETER FOR THE FILE NAME

# COMMAND ----------

# DBTITLE 1,Set data source variable
dbutils.widgets.text("p_data_source", "")
v_data_source = dbutils.widgets.get("p_data_source")

# COMMAND ----------

# MAGIC %md
# MAGIC #### DEFINE SCHEMA FOR CONSTRUCTORS.JSON FILE

# COMMAND ----------

# DBTITLE 1,Define Constructors Schema
from pyspark.sql.types import StructField, StructType, StringType, IntegerType, FloatType, DoubleType, DateType

constructor_schema = "constructorId INTEGER, constructorRef STRING, name STRING, nationality STRING, url STRING"

# COMMAND ----------

# MAGIC %md
# MAGIC #### INGEST CONSTRUCTORS.JSON FILE

# COMMAND ----------

# DBTITLE 1,Load constructors data from raw path
constructors_df = spark.read \
.schema(constructor_schema) \
.json(f"{raw_path}/constructors.json")

display(constructors_df)
constructors_df.printSchema()
print(f"Number of Records Read {constructors_df.count()}")
print(raw_path)

# COMMAND ----------

# MAGIC %md
# MAGIC #### RENAME THE COLUMNS AS REQUIRED

# COMMAND ----------

# DBTITLE 1,Function Invocation from Functions File
# MAGIC %run "../09.Includes/2.functions"

# COMMAND ----------

# DBTITLE 1,Rename Columns and Add File Name
from pyspark.sql.functions import col, current_timestamp, lit

rename_constructors_df = ingest_dtm(constructors_df).withColumnRenamed("constructorId", "constructor_id") \
.withColumnRenamed("constructorRef", "constructor_ref") \
.withColumn("file_name", lit(v_data_source)) \
.drop(col("url"))

display(rename_constructors_df)

# COMMAND ----------

# MAGIC %md
# MAGIC #### WRITE DATA TO DATALAKE AS PARQUET

# COMMAND ----------

# DBTITLE 1,Write Data to Data Lake in Parquet Format
rename_constructors_df.write.mode("overwrite").parquet(f"{processed_path}/constructors")

# COMMAND ----------

# MAGIC %md
# MAGIC #### READ THE DATA WE WROTE TO DATALAKE BACK INTO A DATAFRAME TO PROVE THE WRITE WORKED

# COMMAND ----------

# DBTITLE 1,Load and Validate Constructors Data
validate_constructors_df = spark.read \
.parquet(f"{processed_path}/constructors")

display(validate_constructors_df)
validate_constructors_df.printSchema()
print(f"NUMBER OF RECORDS TO BE PROCESSED: {validate_constructors_df.count()}")

# COMMAND ----------

# DBTITLE 1,Exit Notebook with Constructors Loaded Confirmation
dbutils.notebook.exit("CONSTRUCTORS LOADED IN PROCESSED CONTAINER")

