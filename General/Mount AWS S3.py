# Databricks notebook source
dbutils.fs.ls("dbfs:/FileStore/shared_uploads/ktran38@optumcloud.com/databricks_accessKeys.csv")

# COMMAND ----------

aws_keys_df = spark.read.format("csv").option("header","true").option("sep",",").load("dbfs:/FileStore/shared_uploads/ktran38@optumcloud.com/databricks_accessKeys-2.csv")

# COMMAND ----------

from pyspark.sql.functions import *
import urllib

#set access and secret key variables 
ACCESS_KEY = aws_keys_df.select('AccessKeyID').take(1)[0]['AccessKeyID']
SECRET_KEY = aws_keys_df.select('SecretAccessKey').take(1)[0]['SecretAccessKey']

# COMMAND ----------

#set source url 
AWS_S3_BUCKET = "innovation-enterprise-rawdata"
MOUNT_NAME = "/mnt/innovation-enterprise-rawdata"
SOURCE_URL = "s3a://%s:%s@%s" %(ACCESS_KEY,ENCODED_SECRET_KEY,AWS_S3_BUCKET)

# COMMAND ----------

#mounth AWS S3 bucket to databricks dbfs
dbutils.fs.mount(SOURCE_URL,MOUNT_NAME)

# COMMAND ----------

#check to see if AWS S3 buckets has been mounted properly 
%fs ls '/mnt/innovation-enterprise-rawdata'

# COMMAND ----------

#Read test data from AWS S3 to dataframe
df = spark.read.format("csv").option("header","true").option("sep",",").load("dbfs:/mnt/innovation-enterprise-rawdata/testdata.csv")
display(df)
df.createOrReplaceTempView("AWS_TEST_DATA")

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC FROM AWS_TEST_DATA

# COMMAND ----------

dbutils.fs.unmount ("/mnt/innovation-enterprise-rawdata")