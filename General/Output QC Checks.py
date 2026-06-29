# Databricks notebook source
from pyspark.sql.functions import col, trim, upper
import os, json

envName = os.getenv("envName", "")

dbutils.widgets.text("customer", "", "") #thppdi
dbutils.widgets.text("correlationId", "", "") #1000000000300
dbutils.widgets.text("runId", "1", "") #1
dbutils.widgets.text("pipelineName", "", "") #member-weekly
dbutils.widgets.text("batchStartTime", "","") #20260107082900
dbutils.widgets.text("pipelineConfiguration", "", "") #/dbfs/mnt/dvu/Configs/thppdi/member-weekly/Config_Mem_Thppdi.json
dbutils.widgets.text("isState", "", "") #true/false
dbutils.widgets.text("currentDate", "N/A", "") #2025-08-11
dbutils.widgets.text("stateCode", "N/A", "") #AZ
dbutils.widgets.text("domain", "member", "") #member
dbutils.widgets.text("fileDataType", "IPROELIG", "") #IMPC/DEM/ADDR/PCP/IPROELIG

customer = dbutils.widgets.get("customer")
correlationId = dbutils.widgets.get("correlationId")
runId = dbutils.widgets.get("runId")
pipelineName = dbutils.widgets.get("pipelineName")
fileDataType = dbutils.widgets.get("fileDataType")
domain = dbutils.widgets.get("domain")

# Customer QC reports path
qc_result_path = f"abfss://dvu@dlsoipdimain{envName}.dfs.core.windows.net/Data/{customer}/{pipelineName}/{correlationId}/{runId}/QCResults/OIPDI_QCResults_{correlationId}_{fileDataType}_*.txt"

# Read as pipe-delimited CSV with header
df = (
    spark.read
         .option("header", "true")
         .option("sep", "|")
         .csv(qc_result_path)
)

status = "false"
output_message = ""

# evaluate errors
has_error = (
    df.filter(upper(trim(col("ERRORFLAG"))) == "ERROR")
      .limit(1)
      .count() > 0
)

status = "false" if has_error else "true"
if has_error:
    output_message = (
        f"Errors found in OIPDI_QCResults_{correlationId}_{fileDataType}"
    )
else:
    output_message = (
        f"No errors in QC report for {customer} {domain} {fileDataType}"
    )

payload = {
    "qcChecksRunFlag": status,   # "true" / "false"
    "message": output_message,
    "fileType": fileDataType,
    "customer": customer,
    "domain": domain,
    "correlationId": correlationId,
    "runId": runId
}

# returns payload and exit the notebook
dbutils.notebook.exit(json.dumps(payload))