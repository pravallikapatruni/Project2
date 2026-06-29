# Databricks notebook source
import pyodbc
import json
import pandas as pd
import numpy as np

# COMMAND ----------

odbcPassword = dbutils.secrets.get(scope = "rocket-secret-scope", key = "Rocket-sql-jdbc")
odbc_string = "Driver={ODBC Driver 17 for SQL Server};Server=tcp:dvusqlserver2.database.windows.net,1433;Database=DVUDB_PP_Copy;Uid=dvuadmin;Pwd="+odbcPassword+";Encrypt=yes;TrustServerCertificate=no;Connection Timeout=30;"

# COMMAND ----------

# MAGIC %sh
# MAGIC curl https://packages.microsoft.com/keys/microsoft.asc | apt-key add -
# MAGIC curl https://packages.microsoft.com/config/ubuntu/16.04/prod.list > /etc/apt/sources.list.d/mssql-release.list
# MAGIC sudo apt-get update
# MAGIC sudo ACCEPT_EULA=Y apt-get -q -y install msodbcsql17

# COMMAND ----------


dbutils.widgets.text("correlationId", "", "")
correlationId = dbutils.widgets.get("correlationId")
conn = pyodbc.connect(odbc_string)
cursor = conn.cursor()
cursor.execute("SELECT * FROM  subtasks where subtaskid = 178 ")
for row in cursor:
    raw = json.loads(row[4])
    rawt = raw
    oldCorrelationId = rawt['parameterList']['dataLocationPrv'].split('/')[7]
    query =  "update subtasks set jsonconfig = replace(jsonconfig,'" + oldCorrelationId + "','" + correlationId + "') where subtaskid = 178"
    print("\"" + query + "\"")
    cursor1 = conn.cursor()
    #cursor1.execute("update subtasks set jsonconfig = replace(jsonconfig,'" + oldCorrelationId + "','" + correlationId + "') where subtaskid = 178")

#cursor1.commit()
cursor1.close()
cursor.close()
conn.close()

# COMMAND ----------


correlationId = "1"
clientName = "ucare"
module = "mem"
runId = 2
moduleList = "mem,med,phm,prv".split(",")
correlationIdList = "1,1,1,2".split(",")
segmentCorreDict = {}

qcInfo = spark.read.table("dvu_qc.ucare_qc_info")

#display(qcInfo.module.values.tolist)

for i in range(len(qcInfo.columns)):
    print(qcInfo[qcInfo.columns[i]].to_list())
#print(qcInfo.toList())
#display(people_df)





# COMMAND ----------

if(correlationId == "1"  and clientName == "ucare" and runId > 1):
    itr=0
    for i in moduleList:
        segmentCorreDict[i+"segment"] = correlationIdList[itr]
        itr=itr+1
else:
    print("not exists")

for key,val in segmentCorreDict.items():
    print(key + ":" + val)

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA dvu_qc COMMENT 'This is dvu qc trigger information schema' LOCATION '/hive_metastore';

# COMMAND ----------



# COMMAND ----------

# MAGIC %scala
# MAGIC // Load the data from its source.
# MAGIC
# MAGIC val qcdf = spark.read.format("csv").option("header",true).option("delimiter","|").load("dbfs:/mnt/dvu/Data/test/dvu_qc_Info.txt")
# MAGIC
# MAGIC qcdf.select("clientName").show()
# MAGIC // Write the data to a table.
# MAGIC val table_name = "dvu_qc.ucare_qc_info"
# MAGIC
# MAGIC qcdf.write.saveAsTable(table_name)

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from dvu_qc.ucare_qc_info
# MAGIC

# COMMAND ----------

# MAGIC %scala
# MAGIC //import scala.util.control.Breaks._
# MAGIC var corId = "2"
# MAGIC var df = spark.read.table("dvu_qc.ucare_qc_info")
# MAGIC df.createOrReplaceTempView("tmptable")
# MAGIC
# MAGIC var dataList = spark.sqlContext.sql("select * from tmptable where runId in ( select max(runId) from tmptable where correlationId = 1 )").collect
# MAGIC //var dataList = people_df.collect
# MAGIC for (row <- dataList)
# MAGIC   println(row)
# MAGIC //display(people_df)