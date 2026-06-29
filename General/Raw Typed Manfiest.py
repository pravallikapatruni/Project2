# Databricks notebook source
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DateType, FloatType, TimestampNTZType, DecimalType
import json
import datetime, time
import pytz
import os

# COMMAND ----------

# Clear all widgest
dbutils.widgets.removeAll()

# COMMAND ----------

# Instantiate fields for all input parameters from Datafactory:
dbutils.widgets.text("correlationId", "","")
dbutils.widgets.text("runId", "","")
dbutils.widgets.text("chaseProcessId", "","")
dbutils.widgets.text("customerName", "","")
dbutils.widgets.text("pipelineName", "","")
dbutils.widgets.text("batchStartTime", "","")
dbutils.widgets.text("pipelineConfiguration", "","")

# Get all passed in values from fields declared above:
correlationId = dbutils.widgets.get("correlationId")
runId = dbutils.widgets.get("runId")
chaseProcessId = dbutils.widgets.get("chaseProcessId")
customer = dbutils.widgets.get("customerName")
customerPipeline = dbutils.widgets.get("pipelineName")
startTime = datetime.datetime.strptime(dbutils.widgets.get("batchStartTime"), "%Y%m%d%H%M%S")
endTime = datetime.datetime.now(pytz.timezone('America/Chicago')).replace(tzinfo=None)
pipelineConfiguration = dbutils.widgets.get("pipelineConfiguration")
envName = os.getenv('envName')

rawFilePath = "abfss://"+customer+"@dlsoipdimain"+envName+".dfs.core.windows.net/"+customerPipeline+"/"+correlationId+"/raw/"

# runtime duration Function
def date_diff_in_seconds(dt2, dt1):
  timedelta = dt2 - dt1
  return timedelta.days * 24 * 3600 + timedelta.seconds

def dhms_from_seconds(seconds):
	minutes, seconds = divmod(seconds, 60)
	hours, minutes = divmod(minutes, 60)
	days, hours = divmod(hours, 24)
	total_hours = (days*24)+hours
	return (str(total_hours).zfill(2)+":"+str(minutes).zfill(2)+":"+str(seconds).zfill(2))

# get incoming File Size Function
def get_incoming_File_Size(filePath):
    data = []

    for details in dbutils.fs.ls(filePath):  
        fileName = details.path
        fileSize = details.size/(1024*1024*1024)
        if str(fileSize).startswith('0'):
            zeros = len(str(fileSize).replace(".","")) - len(str(fileSize).replace(".","").lstrip('0'))
            fileSize = str(round(fileSize,zeros))
            data.append((correlationId, runId, fileName, fileSize))
        else:
            fileSize = str(round(fileSize,2))
            data.append((correlationId, runId, fileName, fileSize))
    return(data)

# Create incoming File Size Table
def create_incoming_file_size_tbl(results):

    schema = StructType([   
    StructField("CORRELATION_ID", StringType()),
    StructField("RUN_ID", StringType()),
    StructField("FILE_NAME", StringType()),
    StructField("FILE_SIZE", StringType()),
    ])

    return(spark.createDataFrame(results, schema))

def get_pipeline_domain (configPath):
    with open(configPath,'r') as jsonData:
        data = json.load(jsonData)

    jsonObject = data['parameterMap']
    domainList = [v for k,v in jsonObject.items() if 'DOMAIN' in k.upper()]

    return(domainList)

# Create empty dfMainManifest DateFrame
schema = StructType([   
    StructField("CLIENT_NAME", StringType()),
    StructField("PIPELINE_NAME", StringType()),
    StructField("CORRELATION_ID", StringType()),
    StructField("RUN_ID", StringType()),
    StructField("PROCESS_ID", StringType()),
    StructField("FILE_NAME", StringType()),
    StructField("INCOMING_FILE_SIZE", DecimalType()),
    StructField("REC_COUNT", IntegerType()),
    StructField("BATCH_START_TIME", DateType()),
    StructField("BATCH_END_TIME", DateType()),
    StructField("DURATION", StringType()),
    StructField("PIPELINE_CONFIGURATION", StringType()),
    StructField("CREATION_DTM", DateType())
    ])

dfMainManifest = spark.createDataFrame([], schema)

# Set pipelineDomain Variable
pipelineDomain = get_pipeline_domain(pipelineConfiguration)

# Get incoming file size and create Temp table INCOMING_FILE_SIZE
create_incoming_file_size_tbl(get_incoming_File_Size(rawFilePath)).createOrReplaceTempView("INCOMING_FILE_SIZE")

# Obtain runtime duration, i.e. difference between current instance and passed in start instance
batchDuration = str(dhms_from_seconds(date_diff_in_seconds(endTime,startTime)))

# Loops through all global temp tables for current pipeline and unions all dataframe outputs sets into one dataframe
for domain in pipelineDomain:
    globalTable = "global_temp."+correlationId+"_"+customer+"_"+domain

    dfmanfiest = spark.sql("""                  
            SELECT 
                "{0}" as CLIENT_NAME
                ,"{1}" as PIPELINE_NAME
                ,IBD.CORRELATION_ID
                ,IBD.RUN_ID
                ,"{2}" as PROCESS_ID
                ,IBD.FILE_NAME
                ,LEFT(IFS.FILE_SIZE,LENGTH(REPLACE(IFS.FILE_SIZE,'0.',''))+3) as INCOMING_FILE_SIZE
                ,IBD.RECORDS as REC_COUNT
                ,to_timestamp("{3}",'yyyy-MM-dd HH:mm:ss') as BATCH_START_TIME
                ,to_timestamp("{4}",'yyyy-MM-dd HH:mm:ss') as BATCH_END_TIME
                ,"{5}" as DURATION
                ,"{6}" as PIPELINE_CONFIGURATION
                ,to_timestamp(LOAD_FILE_NAME,'yyyy-MM-dd HH:mm:ss') as LOAD_FILE_NAME
            FROM (
                    SELECT 
                        CORRELATION_ID
                        ,RUN_ID
                        ,LOAD_FILE_NAME as FILE_NAME
                        ,LOAD_FILE_NAME
                        ,COUNT(*) as RECORDS
                    FROM {7}
                    GROUP BY CORRELATION_ID, RUN_ID, LOAD_FILE_NAME
                ) IBD
            INNER JOIN INCOMING_FILE_SIZE IFS ON IBD.CORRELATION_ID = IFS.CORRELATION_ID
                AND IBD.RUN_ID = IFS.RUN_ID
                AND IBD.FILE_NAME = IFS.FILE_NAME
                """.format(customer,customerPipeline,chaseProcessId,startTime,endTime,batchDuration,pipelineConfiguration,globalTable))

    dfMainManifest = dfMainManifest.union(dfmanfiest)
    
# Remove duplicates and Create global temp view from dfMainManifest DataFrame 
dfMainManifest.distinct()
dfMainManifest.createOrReplaceGlobalTempView(correlationId+"_"+pipelineDomain[0]+"_manifest")

# push global temp table (correlationId+"_"+pipelineDomain[0]+"_manifest") output to adf pipeline from Databricks Notebook
dbutils.notebook.exit(correlationId+"_"+pipelineDomain[0]+"_manifest")

# COMMAND ----------

envName = os.getenv('snowflakeEnvName')

# COMMAND ----------

print(envName)