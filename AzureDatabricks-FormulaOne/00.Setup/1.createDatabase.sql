-- Databricks notebook source
-- MAGIC %md
-- MAGIC #### CREATE DATABASE FOR `FormulaOne`

-- COMMAND ----------

-- DBTITLE 1,Remove Existing F1 ETL Database with Cascade
DROP DATABASE IF EXISTS f1_etl CASCADE;

-- COMMAND ----------

-- DBTITLE 1,Initialize F1 ETL Database If Not Exists
CREATE DATABASE IF NOT EXISTS f1_etl;

-- COMMAND ----------

-- DBTITLE 1,Delete Existing F1 Incremental Database If Present
DROP DATABASE IF EXISTS f1_incremental CASCADE;

-- COMMAND ----------

-- DBTITLE 1,Create F1 Incremental Database if Not Exists
CREATE DATABASE IF NOT EXISTS f1_incremental
LOCATION "/mnt/formula1dbdevadls/incremental";

-- COMMAND ----------

-- DBTITLE 1,Drop F1 Delta Database with Cascade If Exists
DROP DATABASE IF EXISTS f1_delta CASCADE;

-- COMMAND ----------

-- DBTITLE 1,Create F1 Delta Database with Storage Location
CREATE DATABASE IF NOT EXISTS f1_delta
LOCATION "/mnt/formula1dbdevadls/deltalake/Transformation";

-- COMMAND ----------

-- DBTITLE 1,Drop F1 Presentation Database If It Exists
DROP DATABASE IF EXISTS f1_presentation CASCADE;

-- COMMAND ----------

-- DBTITLE 1,Create F1 Presentation Database If Absent
CREATE DATABASE IF NOT EXISTS f1_presentation;

-- COMMAND ----------

-- DBTITLE 1,Drop F1 Processed Database If Present
DROP DATABASE IF EXISTS f1_processed;

-- COMMAND ----------

-- DBTITLE 1,Create F1 Processed Database If It Does Not Exist
CREATE DATABASE IF NOT EXISTS f1_processed;

-- COMMAND ----------

-- DBTITLE 1,Confirm Successful Execution of Database Creation Step
-- MAGIC %python
-- MAGIC dbutils.notebook.exit("DATABASE CREATION EXECUTED SUCCESSFULLY")

