# Databricks notebook source
from pyspark.sql.functions import lit
from pyspark.sql import SparkSession
from pyspark.sql.types import *

#recursively list path of all csv files in path directory
def getFullFilePath(main_path, csv_files = [], files_to_treat = []):
    for file_path in dbutils.fs.ls(main_path):
        files_to_treat.append(file_path)
        while files_to_treat:
            path = files_to_treat.pop(0).path
            if path.endswith('/'):
                files_to_treat += dbutils.fs.ls(path)
            elif not path.endswith('/') and "unzipped" in path:
                csv_files.append(path)
    return(csv_files)

# COMMAND ----------

main_path = "abfss://healthfirstpdi@dlsoipdimaintest2.dfs.core.windows.net/Raw Files/2021_unzipped/all"

month 

for file_path in dbutils.fs.ls(main_path):
    if "instpostpay_incoming_" in file_path and "Jan"

# COMMAND ----------

