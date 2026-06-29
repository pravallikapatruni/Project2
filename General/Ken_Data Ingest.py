# Databricks notebook source
display(dbutils.fs.ls("abfss://bcbsmipdi@dlsoipdimaintest2.dfs.core.windows.net/Nasco/"))

# COMMAND ----------

from pyspark.sql.functions import lit
from pyspark.sql import SparkSession
from pyspark.sql.types import *

#recursively list path of all csv files in path directory
def getFullFilePath(main_path):
    csv_files = []
    for file_path in dbutils.fs.ls(main_path):
        files_to_treat = []
        files_to_treat.append(file_path)
        while files_to_treat:
            path = files_to_treat.pop(0).path
            if path.endswith('/'):
                files_to_treat += dbutils.fs.ls(path)
            elif not path.endswith('/') and "unzipped" in path:
                csv_files.append(path)
    return(csv_files)
    

# COMMAND ----------

mainPath = "abfss://bcbsmipdi@dlsoipdimaintest2.dfs.core.windows.net/Nasco/"

df = spark.createDataFrame([], StructType([]))

for filePath in getFullFilePath(mainPath):
    fullfilePath = filePath
    lengthOfPath = len(fullfilePath.split("/"))
    if "Claims" in fullfilePath:
        FileName = filePath.split("/")[lengthOfPath-1]
        
        df1 = spark.read.option("header",True).option("delimiter",",").csv(fullfilePath)
        df1 = df1.withColumn("FIleName",lit(FileName))
        
        if len(df.schema) == 0:
            df = spark.createDataFrame([], df1.schema)
            df = df.union(df1)
        else:
            df = df.union(df1)
            
df.createOrReplaceTempView("TEST")

# COMMAND ----------

df.createOrReplaceTempView("TEST")

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC select fileName, count(*)
# MAGIC from TEST
# MAGIC group by fileName
# MAGIC

# COMMAND ----------

