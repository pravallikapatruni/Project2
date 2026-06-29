# Databricks notebook source
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DateType, FloatType
import json
import datetime, time
import pytz

# COMMAND ----------

dbutils.widgets.removeAll()

# COMMAND ----------

# Instantiate fields for all input parameters from Datafactory:
dbutils.widgets.text("correlationId", "","")
dbutils.widgets.text("runId", "","")
dbutils.widgets.text("chaseProcessId", "","")
dbutils.widgets.text("customer", "","")
dbutils.widgets.text("customerPipeline", "","")
dbutils.widgets.text("batchStartTime", "","")
dbutils.widgets.text("client", "","")
dbutils.widgets.text("clientPipeline", "","")

# Get all passed in values from fields declared above:
correlationId = dbutils.widgets.get("correlationId")
runId = dbutils.widgets.get("runId")
chaseProcessId = dbutils.widgets.get("chaseProcessId")
customer = dbutils.widgets.get("customer")
customerPipeline = dbutils.widgets.get("customerPipeline")
startTime = datetime.datetime.strptime(dbutils.widgets.get("batchStartTime"), "%Y%m%d%H%M%S")
endTime = datetime.datetime.now(pytz.timezone('America/Chicago')).replace(tzinfo=None)
claimIngestTable = "bcbsmipdi_nasco_paid_claim."+correlationId+"_claim_ingest"
client = dbutils.widgets.get("client") 
clientPipeline = dbutils.widgets.get("clientPipeline") #"bcbsmipdi_nasco_postpay_claim_avalon"

# Get all file Paths for claims, cdm, and avalon output
#PostPayClaimPath = "dbfs:/mnt/bcbsmipdi/nasco-paid-claim/00data/FEP-6months-Historical/claims/"+correlationId
PostPayClaimPath = "dbfs:/mnt/"+customer+"/"+customerPipeline+"/"+correlationId+"/raw/"
cdmPath = "dbfs:/mnt/"+customer+"/"+customerPipeline+"/"+correlationId+"/Common_Data_Model/"
AvalonOutputPath = "dbfs:/mnt/"+customer+"/"+clientPipeline+"/"+correlationId+"/avalon_out/"

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC --Create bcbsmipdi_nasco_postpay_claim.INCOMING_BATCH_DETAILS if not exists
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS bcbsmipdi_nasco_postpay_claim.INCOMING_BATCH_DETAILS
# MAGIC             (
# MAGIC               --id monotonically_increasing_id()+1,
# MAGIC               INCOMING_BATCH_DETAILS_ID BIGINT,
# MAGIC               OUTGOING_BATCH_DETAILS_ID BIGINT,
# MAGIC               CORRELATION_ID VARCHAR(50),
# MAGIC               RUN_ID INT,  
# MAGIC               OPTUM_CHASE_PROCESS_ID VARCHAR(75),      
# MAGIC               CUSTOMER VARCHAR(255),     
# MAGIC               PIPELINE_NAME VARCHAR(255),
# MAGIC               FILE_NAME VARCHAR(255),
# MAGIC               FILE_DATE VARCHAR(255),
# MAGIC               INCOMING_RECORDS BIGINT,
# MAGIC               INCOMING_FILE_SIZE DECIMAL(38,2),
# MAGIC               OPTUM_BATCH_START_TM VARCHAR(50),
# MAGIC               OPTUM_BATCH_END_TM VARCHAR(50),
# MAGIC               DURATION VARCHAR(25),
# MAGIC               UPDATE_DTM TIMESTAMP
# MAGIC );
# MAGIC
# MAGIC --Create bcbsmipdi_nasco_postpay_claim.OUTGOING_BATCH_DETAILS if not exists
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS bcbsmipdi_nasco_postpay_claim.OUTGOING_BATCH_DETAILS
# MAGIC             (
# MAGIC               OUTGOING_BATCH_DETAILS_ID BIGINT,
# MAGIC               CORRELATION_ID VARCHAR(50),
# MAGIC               RUN_ID INT,             
# MAGIC               OPTUM_CHASE_PROCESS_ID VARCHAR(75),
# MAGIC               OUTGOING_CDM_FILE_SIZE DECIMAL(38,2),
# MAGIC               CLIENT VARCHAR(255),
# MAGIC               CLIENT_PIPELINE_NAME VARCHAR(255),
# MAGIC               CLIENT_OUTGOING_RECORDS BIGINT,
# MAGIC               CLIENT_OUTGOING_FILE_SIZE DECIMAL(38,2),
# MAGIC               UPDATE_DTM TIMESTAMP
# MAGIC );

# COMMAND ----------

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
        fileName = details.name
        fileSize = round(details.size/(1024*1024*1024),2)
        data.append((correlationId, runId, fileName, fileSize))
    return(data)

# Create incoming File Size Table
def create_incoming_file_size_tbl(results):

    schema = StructType([   
    StructField("CORRELATION_ID", StringType()),
    StructField("RUN_ID", StringType()),
    StructField("FILE_NAME", StringType()),
    StructField("FILE_SIZE", FloatType()),
    ])

    return(spark.createDataFrame(results, schema))

# get outgoing File Size Function
def get_outgoing_File_Size(filePath):

    for details in dbutils.fs.ls(filePath):  
        fileSize = round(details.size/(1024*1024*1024),2)
    return(fileSize)

# Create outgoing File Size Table
def create_outgoing_file_size_tbl(results):

    schema = StructType([   
    StructField("OUTGOING_BATCH_DETAILS_ID", IntegerType()),                  
    StructField("CORRELATION_ID", StringType()),
    StructField("RUN_ID", StringType()),
    StructField("FILE_NAME", StringType()),
    StructField("FILE_SIZE", FloatType()),
    ])

    return(spark.createDataFrame(results, schema))

# COMMAND ----------

#Get Max of Incoming and Outgoing Batch_Details_ID

maxIdResults = spark.sql("""
        SELECT 
            COALESCE(MAX(INCOMING_BATCH_DETAILS_ID),0) AS INCOMING_BATCH_DETAIL_ID
            ,COALESCE(MAX(OUTGOING_BATCH_DETAILS_ID),0)+(monotonically_increasing_id()+1) AS OUTGOING_BATCH_DETAILS_ID
        FROM bcbsmipdi_nasco_postpay_claim.INCOMING_BATCH_DETAILS
""").first()

maxIncomingBatchDetailsID = maxIdResults[0]
maxOutgoingBatchDetailsID = maxIdResults[1]

# Get incoming file size and create Temp table INCOMING_FILE_SIZE
create_incoming_file_size_tbl(get_incoming_File_Size(PostPayClaimPath)).createOrReplaceTempView("INCOMING_FILE_SIZE")

#Get outgoing file size for avalon out files
avalonOutFileSize = get_outgoing_File_Size(AvalonOutputPath)

#Get outgoing file size for Claims CDM files
claimsCDMFileSize = get_outgoing_File_Size(cdmPath)

#Obtain runtime duration, i.e. difference between current instance and passed in start instance
batchDuration = dhms_from_seconds(date_diff_in_seconds(endTime,startTime))

# Insert New Batch Details into bcbsmipdi_nasco_postpay_claim.INCOMING_BATCH_DETAILS
spark.sql("""
    SELECT *
    FROM (
            SELECT *
            FROM bcbsmipdi_nasco_postpay_claim.INCOMING_BATCH_DETAILS

            UNION 

            SELECT 
                CAST(BD.FILE_ORDER_ID+{0} as BIGINT) as INCOMING_BATCH_DETAILS_ID
                ,CAST({1} as BIGINT) as OUTGOING_BATCH_DETAILS_ID
                ,"{2}" as CORRELATION_ID
                ,CAST({3} as INT) as RUN_ID  
                ,"{4}" as OPTUM_CHASE_PROCESS_ID 
                ,"{5}" as CUSTOMER
                ,"{6}" as PIPELINE_NAME
                ,BD.FILE_NAME
                ,CONCAT(SUBSTR(FILE_DATE, 0, 4),"-",SUBSTR(FILE_DATE,5,2),"-",RIGHT(FILE_DATE,2)) as FILE_DATE
                ,BD.INCOMING_RECORDS
                ,CAST(IFS.FILE_SIZE as DECIMAL(38,2)) as INCOMING_FILE_SIZE
                ,"{7}"as OPTUM_BATCH_START_TM
                ,date_format("{8}",'yyyy-MM-dd HH:mm:ss') as OPTUM_BATCH_END_TM
                ,"{9}" as DURATION
                ,date_format(UPDATE_DTM,'yyyy-MM-dd HH:mm:ss') as UPDATE_DTM
            FROM (
                    SELECT 
                        claimHeaderClientFieldsValue_24 as FILE_NAME
                        ,count(*) as INCOMING_RECORDS
                        ,CAST(SPLIT(REPLACE(claimHeaderClientFieldsValue_24,'.txt'),'_')[SIZE(SPLIT(REPLACE(claimHeaderClientFieldsValue_24,'.txt'),'_'))-1] AS STRING) as FILE_DATE
                        ,ROW_NUMBER()OVER(ORDER BY CAST(SPLIT(REPLACE(claimHeaderClientFieldsValue_24,'.txt'),'_')[SIZE(SPLIT(REPLACE(claimHeaderClientFieldsValue_24,'.txt'),'_'))-1] AS INT) ASC) as FILE_ORDER_ID
                        ,REPLACE(CAST(date_format(from_utc_timestamp(current_timestamp(), 'America/Chicago'),'yyyy-MM-dd HH:mm:ss') as STRING),"T"," ") as UPDATE_DTM
                    FROM {10} 
                    GROUP BY claimHeaderClientFieldsLabel_24, claimHeaderClientFieldsValue_24
                ) BD --(BATCH_DETAILS)
            INNER JOIN INCOMING_FILE_SIZE IFS ON LTRIM(RTRIM(BD.FILE_NAME)) = LTRIM(RTRIM(IFS.FILE_NAME))
        ) combined
    ORDER BY INCOMING_BATCH_DETAILS_ID ASC
""".format(maxIncomingBatchDetailsID, maxOutgoingBatchDetailsID, correlationId, runId, chaseProcessId, customer, customerPipeline, startTime, endTime, batchDuration, claimIngestTable)).write.mode("overwrite").format("delta").saveAsTable("bcbsmipdi_nasco_postpay_claim.INCOMING_BATCH_DETAILS")

# Read AVALON_HPCLAIM_DATA output file into dataframe and create temp view "AVALON_HPCLAIM_DATA"
df_avalon = spark.read.format("csv").option("delimiter","~").option("header",False).load(AvalonOutputPath + "*.txt")
df_avalon.createOrReplaceTempView("AVALON_HPCLAIM_DATA")

# Insert Outgoing CDM File Size, Avalon Output File Size and Number of Records Sent to Avalon to bcbsmipdi_nasco_postpay_claim.OUTGOING_BATCH_DETAILS 
outgoingDf = spark.sql("""
    SELECT *
    FROM (
            SELECT *
            FROM bcbsmipdi_nasco_postpay_claim.OUTGOING_BATCH_DETAILS

            UNION 

            SELECT 
                {0} as OUTGOING_BATCH_DETAILS_ID
                ,{1} as CORRELATION_ID
                ,CAST({2} as INT) as RUN_ID  
                ,"{3}" as OPTUM_CHASE_PROCESS_ID 
                ,{4} as OUTGOING_CDM_FILE_SIZE
                ,"{5}" as CLIENT
                ,"{6}" as CLIENT_PIPELINE_NAME
                ,CAST(SPLIT(_c0,"\t")[1] as INT) as CLIENT_OUTGOING_RECORDS
                ,{7} as CLIENT_OUTGOING_FILE_SIZE
                ,CAST(date_format(from_utc_timestamp(current_timestamp(), 'America/Chicago'),'yyyy-MM-dd HH:mm:ss') as STRING) as UPDATE_DTM
            FROM AVALON_HPCLAIM_DATA
            WHERE LEFT(_c0,3) IN ('FTR')
        ) combined
    ORDER BY OUTGOING_BATCH_DETAILS_ID ASC
""".format(maxOutgoingBatchDetailsID, correlationId, runId, chaseProcessId, claimsCDMFileSize, client, clientPipeline,avalonOutFileSize)).write.mode("overwrite").format("delta").saveAsTable("bcbsmipdi_nasco_postpay_claim.OUTGOING_BATCH_DETAILS")

#send dataframe results to adf in json formatting.
dbutils.notebook.exit(spark.sql("""
        SELECT 
        --UPPER(IBD.CUSTOMER) as CUSTOMER
        --,IBD.PIPELINE_NAME
        IBD.FILE_DATE
        ,SUM(IBD.INCOMING_RECORDS) as INCOMING_RECORDS
        ,SUM(CAST(INCOMING_FILE_SIZE as DECIMAL(38,2))) as INCOMING_FILE_SIZE
        ,OBD.OUTGOING_CDM_FILE_SIZE
        --,OBD.CLIENT_PIPELINE_NAME
        ,OBD.CLIENT_OUTGOING_RECORDS
        ,OBD.CLIENT_OUTGOING_FILE_SIZE
        ,IBD.OPTUM_BATCH_START_TM as BATCH_START_TM
        ,IBD.OPTUM_BATCH_END_TM as BATCH_END_TM
        ,IBD.DURATION
        --,CAST(OBD.UPDATE_DTM as DATE) as UPDATE_DTM
        FROM bcbsmipdi_nasco_postpay_claim.INCOMING_BATCH_DETAILS IBD 
        INNER JOIN bcbsmipdi_nasco_postpay_claim.OUTGOING_BATCH_DETAILS OBD ON IBD.CORRELATION_ID = OBD.CORRELATION_ID
            AND IBD.RUN_ID = OBD.RUN_ID
            AND IBD.OUTGOING_BATCH_DETAILS_ID = OBD.OUTGOING_BATCH_DETAILS_ID
        WHERE CAST(OBD.UPDATE_DTM as DATE) = CAST(from_utc_timestamp(current_timestamp(), 'America/Chicago') as DATE)
        GROUP BY IBD.FILE_DATE, IBD.CUSTOMER, IBD.PIPELINE_NAME, OBD.CLIENT_PIPELINE_NAME, OBD.OUTGOING_CDM_FILE_SIZE, OBD.CLIENT_OUTGOING_RECORDS,OBD.CLIENT_OUTGOING_FILE_SIZE, IBD.OPTUM_BATCH_START_TM, IBD.OPTUM_BATCH_END_TM, IBD.DURATION, OBD.UPDATE_DTM
""").toJSON().first())