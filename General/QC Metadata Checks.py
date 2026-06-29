# Databricks notebook source
import os
import json

envName = os.getenv("envName", "")

dbutils.widgets.text("customer", "", "") #thppdi
dbutils.widgets.text("correlationId", "", "") #1000000000300
dbutils.widgets.text("runId", "1", "") #1
dbutils.widgets.text("pipelineName", "", "") #member-weekly
dbutils.widgets.text("batchStartTime", "","") #20260107082900
dbutils.widgets.text("pipelineConfiguration", "", "") #/dbfs/mnt/dvu/Configs/thppdi/member-weekly/Config_Mem_Thppdi.json
dbutils.widgets.text("domain", "member", "") #member

customer = dbutils.widgets.get("customer")
correlationId = dbutils.widgets.get("correlationId")
runId = dbutils.widgets.get("runId")
pipelineName = dbutils.widgets.get("pipelineName")
domain = dbutils.widgets.get("domain")

qc_metadata_temp_path = f"abfss://dvu@dlsoipdimain{envName}.dfs.core.windows.net/Data/{customer}/{pipelineName}/{correlationId}/{runId}/QCMetadata/temp/"
print(qc_metadata_temp_path)

# read all JSON files in the folder and sort
df = spark.read.json(qc_metadata_temp_path)
df_metadata_sorted = df.orderBy(df.columns, ascending=True)
 
# write to a single JSON file
qc_metadata_output_path = f"abfss://dvu@dlsoipdimain{envName}.dfs.core.windows.net/Data/{customer}/{pipelineName}/{correlationId}/{runId}/QCMetadata/"

df_metadata_sorted.coalesce(1).write.mode("overwrite").json(qc_metadata_output_path)

# rename JSON file
filename = f"OIPDI_QCMetadata_{customer}_{correlationId}.json"
output_dir = qc_metadata_output_path
files = dbutils.fs.ls(output_dir)
json_files = [f.path for f in files if f.name.endswith(".json")][0]

if json_files:
    dbutils.fs.mv(json_files, f"{output_dir}{filename}", True)

# COMMAND ----------

from pyspark.sql.functions import every

# final qc metadata output path
final_qc_metadata_path = f"abfss://dvu@dlsoipdimain{envName}.dfs.core.windows.net/Data/{customer}/{pipelineName}/{correlationId}/{runId}/QCMetadata/OIPDI_QCMetadata_{customer}_{correlationId}.json"

# read qc metadata json, create df and check run flags
df_final_qc_checks = spark.read.json(final_qc_metadata_path)

check_run_flags = df_final_qc_checks.select(
    every("qcChecksRunFlag").alias("check_run_flags")
).collect()[0]["check_run_flags"]

finalQcRunFlag = "true" if check_run_flags else "false"

dbutils.notebook.exit(json.dumps({
    "finalQcRunFlag": finalQcRunFlag,
    "QCMetadata": final_qc_metadata_path,
    "Status": f"QC Metadata Checks Completed Successfully for {customer} {domain} with correlationId = {correlationId}"
}))