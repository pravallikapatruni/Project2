# Databricks notebook source
# MAGIC %md ##Reading values from widgets

# COMMAND ----------

dbutils.widgets.text("CORRELATION_ID", "1", "1")
CORRELATION_ID = dbutils.widgets.get("CORRELATION_ID")

dbutils.widgets.text("CORRELATION_ID", "1", "1")
CORRELATION_ID = dbutils.widgets.get("CORRELATION_ID")

dbutils.widgets.text("RUN_ID", "1", "1")
RUN_ID = dbutils.widgets.get("RUN_ID")

dbutils.widgets.text("CUSTOMER_NAME", "default_customer", "default_customer")
CUSTOMER_NAME = dbutils.widgets.get("CUSTOMER_NAME")

dbutils.widgets.text("PIPELINE_NAME", "default_pipeline", "default_pipeline")
PIPELINE_NAME = dbutils.widgets.get("PIPELINE_NAME")

dbutils.widgets.text("DATABASE", "oipdi_postpay_provider_weekly", "oipdi_postpay_provider_weekly")
DATABASE = dbutils.widgets.get("DATABASE")

dbutils.widgets.text("VIEW_NAME", "default_view", "default_view")
VIEW_NAME = dbutils.widgets.get("VIEW_NAME")

# COMMAND ----------

import requests
import json
import logging
import pyspark.sql.functions as F
import pyspark.sql.types as T

# COMMAND ----------

# dbutils.secrets.list("keyvault-managed")

# COMMAND ----------

# MAGIC %md ## Source Data

# COMMAND ----------

# provider data from oipdi_provider_mastering.ucare_provider_weekly_1_1_provider_valid
# mastered history table - oipdi_provider_mastering.ucare_mastered_provider_history

#DATABASE_NAME = 'oipdi_provider_mastering'
#COMMON_TABLE_PREFIX = f"{DATABASE_NAME}.{DATABASE}_{CORRELATION_ID}_{RUN_ID}"
#provider_table_name = f"{COMMON_TABLE_PREFIX}_provider_valid"

#display(COMMON_TABLE_PREFIX)
#provider_validdata = spark.sql("select * from oipdi_provider_mastering.ucare_provider_weekly_1_1_provider_valid")
#display(provider_validdata).limt(1)
mastereddata = spark.sql(f"""
SELECT * FROM oipdi_provider_mastering.CUSTOMER_NAME_mastered_provider_history
;""") 
mastereddata.createOrReplaceTempView("MasteredData")

# COMMAND ----------

# MAGIC %md ## Token Generation

# COMMAND ----------

#Token Generation
tokenUrl = "https://epim-prod-api.auth.us-east-1.amazoncognito.com/oauth2/token"

tokenPayload = {
        "client_id": '710s7tm9nu62i12rdl2simbjj7', #dbutils.secrets.get("keyvault-managed", "oath-client-id"),
        "client_secret": '1pdeil82g1tnscmodf0srahu96pt8bchnm23gccr9uperib7id0p', #dbutils.secrets.get("keyvault-managed", "oath-client-secret"),
        "grant_type": "client_credentials"
    }

response = requests.post(tokenUrl, data=tokenPayload)
token = response.json()['access_token']

# COMMAND ----------

# MAGIC %md
# MAGIC ##Request Generation
# MAGIC

# COMMAND ----------

#Getting the data from Provide_valid table 
provider_validdata = spark.sql("select * from oipdi_provider_mastering.ucare_postpay_provider_weekly_33_1_postpay_valid")
display(provider_validdata)

mastereddata = spark.sql(f"""
SELECT * FROM DATABASE.ucare_mastered_provider_history
;""") 

mastereddata.createOrReplaceTempView("MasteredData")

# COMMAND ----------

display(provider_validdata)

# COMMAND ----------

NpiAndRolecodeDF = provider_validdata.select("provider.providerNpi","provider.providerRoleCode","provider.providerClientId")

NpiAndRolecodeDF.createOrReplaceTempView("NpiRoleClientId")

# COMMAND ----------

# MAGIC %md ##Filtering records with history mastered table

# COMMAND ----------

Deltarecords = spark.sql(f"""
SELECT a.providerRoleCode,a.providerNpi,b.providerEpimId,a.providerClientId FROM NpiRoleClientId as a
left join MasteredData as b on a.providerNpi = b.providerNpi
where (a.providerRoleCode = '01' and right(b.providerEpimId,1) != 'P') or (a.providerRoleCode != '01' and right(b.providerEpimId,1) != 'O')
or (b.providerEpimId is null) or (b.providerEpimId = 'Not Found')
""").distinct()

# COMMAND ----------

                                                       
table_path = "oipdi_provider_mastering.deltanew"
Deltarecords.write.format("delta").mode("OverWrite").saveAsTable(table_path)

# COMMAND ----------

# MAGIC %md ## DetailOrganization & detailPractitioner Requests

# COMMAND ----------

from pyspark.sql.functions import concat, lit,expr,col

practitionerDF=Deltarecords.filter("providerRoleCode = '01'")
detailPractitionerDF = practitionerDF.withColumn("URL", concat(lit("https://api-stage.optum-epim-prod.net/api/epim/v1/detailPractitioner/"), practitionerDF["providerNpi"]))
       
OrganizationDF=Deltarecords.filter("providerRoleCode != '01'")
detailOrganizationDF = OrganizationDF.withColumn("URL", concat(lit("https://api-stage.optum-epim-prod.net/api/epim/v1/detailOrganization/"), OrganizationDF["providerNpi"]))
    

# COMMAND ----------

table_path3 = "oipdi_provider_mastering.practitioner_requests"
table_path4 = "oipdi_provider_mastering.organization_requests"
detailPractitionerDF.write.format("delta").mode("OverWrite").saveAsTable(table_path3)
detailOrganizationDF.write.format("delta").mode("OverWrite").saveAsTable(table_path4)

# COMMAND ----------

# MAGIC %md ##Detail Organization Responses

# COMMAND ----------

url_list = detailOrganizationDF.select("URL").rdd.flatMap(lambda x: x).collect()
detailOrganizationDFResponses = []

for x in url_list:
    api_endpoint_practioner = x
    api_headers = {
        "Content-Type": "application/json",
        "Accept": "application/json",
        "token": token
    }
        
    api_request = requests.get(api_endpoint_practioner, headers=api_headers, timeout=30)
    
    api_request_json = api_request.json()
    
    if 'total' in api_request_json:
        if api_request_json['total'] == 1:
            providerEpimId = api_request_json['entry'][1]['response']['outcome']['id']
            NPI = api_request_json['entry'][1]['response']['outcome']['entry'][0]['resource']['identifier'][0]['value']
            detailOrganizationDFResponses.append((NPI,providerEpimId, x))
            api_request_json = {}
        else:
            detailOrganizationDFResponses.append((NPI,null, x))
            api_request_json = {}
    else:
        detailOrganizationDFResponses.append((NPI,null, x))
            api_request_json = {}

# COMMAND ----------

display(detailOrganizationDF)

# COMMAND ----------

url_list = detailOrganizationDF.select("URL").rdd.flatMap(lambda x: x).collect()
detailOrganizationDFResponses = []

for x in url_list:
    api_endpoint_practioner = x
    api_headers = {
        "Content-Type": "application/json",
        "Accept": "application/json",
        "token": token
    }
        
    api_request = requests.get(api_endpoint_practioner, headers=api_headers, timeout=30)
    
    api_request_json = api_request.json()
    
    if 'total' in api_request_json:
        if api_request_json['total'] == 1:
            providerEpimId = api_request_json['entry'][1]['response']['outcome']['id']
            NPI = api_request_json['entry'][1]['response']['outcome']['entry'][0]['resource']['identifier'][0]['value']
            detailOrganizationDFResponses.append((NPI,providerEpimId, x))
            api_request_json = {}
        else:
            detailOrganizationDFResponses.append((NPI,"null", x))
            api_request_json = {}
    else:
        #NPI = detailOrganizationDF.["providerNpi"]
        NPI = x[-10:]
        detailOrganizationDFResponses.append((NPI,"null", x))
        api_request_json = {}

# COMMAND ----------

display(detailOrganizationDF["providerNpi"])

# COMMAND ----------

detailOrganizationDFResponses

# COMMAND ----------

OrganizationResponsesDF= spark.createDataFrame(detailOrganizationDFResponses,["NPI","providerEpimId","URL"])

# COMMAND ----------

detailOrganizationDFResponsesTablepath = "oipdi_provider_mastering.detailOrganizationDFResponses"
OrganizationResponsesDF.write.format("delta").mode("OverWrite").saveAsTable(detailOrganizationDFResponsesTablepath)

# COMMAND ----------

# MAGIC %md ##DetailPractitioner Responses

# COMMAND ----------

detailPractitionerDFurl_list = detailPractitionerDF.select("URL").rdd.flatMap(lambda x: x).collect()
detailPractitionerDFResponses = []

for x in detailPractitionerDFurl_list:
    api_endpoint_practioner = x
    api_headers = {
        "Content-Type": "application/json",
        "Accept": "application/json",
        "token": token
    }
        
    api_request = requests.get(api_endpoint_practioner, headers=api_headers, timeout=30)
    
    api_request_json = api_request.json()
    
    if 'total' in api_request_json:
        if api_request_json['total'] == 1:
            providerEpimId = api_request_json['entry'][1]['response']['outcome']['id']
            NPI = api_request_json['entry'][1]['response']['outcome']['entry'][0]['resource']['identifier'][0]['value']
            detailPractitionerDFResponses.append((NPI,providerEpimId, x))
            api_request_json = {}

        else:
            detailPractitionerDFResponses.append((NPI,null, x))
            api_request_json = {}

# COMMAND ----------

detailPractitionerDFResponses

# COMMAND ----------

PractitionerResponsesDF= spark.createDataFrame(detailPractitionerDFResponses,["NPI","providerEpimId","URL"])
DetailPractitionerResponsesDFTablepath = "oipdi_provider_mastering.DetailPractitionerResponsesTable"
PractitionerResponsesDF.write.format("delta").mode("OverWrite").saveAsTable(DetailPractitionerResponsesDFTablepath)


# COMMAND ----------

FinalresponseDF = OrganizationResponsesDF.union(PractitionerResponsesDF)

FinalresponseDFTablepath = "oipdi_provider_mastering.ucare_postpay_provider_weekly_33_1_responses"
FinalresponseDF.write.format("delta").mode("OverWrite").saveAsTable(FinalresponseDFTablepath)