# Databricks notebook source
# MAGIC %md ##Reading values from widgets

# COMMAND ----------

dbutils.widgets.text("CORRELATION_ID", "", "")
CORRELATION_ID = dbutils.widgets.get("CORRELATION_ID")

dbutils.widgets.text("RUN_ID", "1", "1")
RUN_ID = dbutils.widgets.get("RUN_ID")

dbutils.widgets.text("CUSTOMER_NAME", "default_customer", "default_customer")
CUSTOMER_NAME = dbutils.widgets.get("CUSTOMER_NAME")

dbutils.widgets.text("PIPELINE_NAME", "default_pipeline", "default_pipeline")
PIPELINE_NAME = dbutils.widgets.get("PIPELINE_NAME")

dbutils.widgets.text("DATABASE", "ucare_postpay_provider_weekly", "ucare_postpay_provider_weekly")
DATABASE = dbutils.widgets.get("DATABASE")

dbutils.widgets.text("VIEW_NAME", "default_view", "default_view")
VIEW_NAME = dbutils.widgets.get("VIEW_NAME")

# COMMAND ----------

# MAGIC %md ## Source Data

# COMMAND ----------

import requests
import json
import logging
import pyspark.sql.functions as F
import pyspark.sql.types as T

# dbutils.secrets.list("keyvault-managed")


# provider data from oipdi_provider_mastering.ucare_provider_weekly_1_1_provider_valid
# mastered history table - oipdi_provider_mastering.ucare_mastered_provider_history

#DATABASE_NAME = 'oipdi_provider_mastering'
#COMMON_TABLE_PREFIX = f"{DATABASE_NAME}.{DATABASE}_{CORRELATION_ID}_{RUN_ID}"
#provider_table_name = f"{COMMON_TABLE_PREFIX}_provider_valid"


#Token Generation
tokenUrl = "https://epim-prod-api.auth.us-east-1.amazoncognito.com/oauth2/token"

tokenPayload = {
        "client_id": '710s7tm9nu62i12rdl2simbjj7', #dbutils.secrets.get("keyvault-managed", "oath-client-id"),
        "client_secret": '1pdeil82g1tnscmodf0srahu96pt8bchnm23gccr9uperib7id0p', #dbutils.secrets.get("keyvault-managed", "oath-client-secret"),
        "grant_type": "client_credentials"
    }

response = requests.post(tokenUrl, data=tokenPayload)
token = response.json()['access_token']

display(token)

# COMMAND ----------

# MAGIC %md
# MAGIC ##Request Generation
# MAGIC

# COMMAND ----------

DATABASE_NAME = 'oipdi_provider_mastering'
COMMON_TABLE_PREFIX = f"{DATABASE_NAME}.{DATABASE}_{CORRELATION_ID}_{RUN_ID}"

# Getting provider data from ingest table
provider_table_name = f"{COMMON_TABLE_PREFIX}_postpay_ingest"

# Creating tables with NPI and Without NPI
#tableWithNpipath = f"{COMMON_TABLE_PREFIX}_postpay_withnpi"
#tableWithoutNpipath = f"{COMMON_TABLE_PREFIX}_postpay_withoutnpi"

#provider_data_with_NPIDF = spark.sql(f"SELECT provider FROM {provider_table_name} where provider.providerNpi is not null")
#provider_data_without_NPIDF = spark.sql(f"SELECT provider FROM {provider_table_name} where provider.providerNpi is null")

#provider_data_with_NPIDF.write.mode("OverWrite").saveAsTable(tableWithNpipath)
#provider_data_without_NPIDF.write.mode("OverWrite").saveAsTable(tableWithoutNpipath)


#Getting the data from with NPI and without NPI
provider_table_withNPI = f"{COMMON_TABLE_PREFIX}_postpay_withnpi"
provider_table_withoutNPI = f"{COMMON_TABLE_PREFIX}_postpay_withoutnpi"

provider_datawithNPI = spark.sql(f"SELECT * FROM {provider_table_withNPI}")
provider_datawithoutNPI = spark.sql(f"SELECT * FROM {provider_table_withoutNPI} ")


# COMMAND ----------

#Getting the data from Mastered History table 
MasteredHistoryData = spark.sql(f"""SELECT * FROM oipdi_provider_mastering.ucare_mastered_provider_history;""") 
MasteredHistoryData.createOrReplaceTempView("MasteredHistoryData")

display(MasteredHistoryData)

# COMMAND ----------

#Getting the Provider information like NPI,RoleCode,ProviderCLientId
NpiAndRolecodeDF = provider_datawithNPI.select("provider.providerNpi","provider.providerRoleCode","provider.providerClientId")
NpiAndRolecodeDF.createOrReplaceTempView("NpiRoleClientId")

display(NpiAndRolecodeDF)

# COMMAND ----------

# MAGIC %md ##Filtering records with history mastered table

# COMMAND ----------

Deltarecords = spark.sql(f"""
SELECT a.providerRoleCode,a.providerNpi,b.providerEpimId,a.providerClientId FROM NpiRoleClientId as a
left join MasteredHistoryData as b on a.providerNpi = b.providerNpi
where (a.providerRoleCode = '01' and right(b.providerEpimId,1) != 'P') or (a.providerRoleCode != '01' and right(b.providerEpimId,1) != 'O')
or (b.providerEpimId is null) or (b.providerEpimId = 'Not Found')
""").distinct()

display(Deltarecords)

# COMMAND ----------

#Creating a Delta table with delta records which we need to process.                                                      
#Creating a Delta table with delta records which we need to process.                                                      
# Creating a Parquet table with delta records which we need to process.
table_path = f"{COMMON_TABLE_PREFIX}_deltanew"
Deltarecords.write.format("delta").mode("OverWrite").saveAsTable(table_path)

display(table_path)

# COMMAND ----------

# MAGIC %md ## DetailOrganization & detailPractitioner Requests

# COMMAND ----------

from pyspark.sql.functions import concat, lit,expr,col

practitionerDF=Deltarecords.filter("providerRoleCode = '01'")
detailPractitionerDF = practitionerDF.withColumn("URL", concat(lit("https://api-stage.optum-epim-prod.net/api/epim/v1/detailPractitioner/"), practitionerDF["providerNpi"]))
       
OrganizationDF=Deltarecords.filter("providerRoleCode != '01'")
detailOrganizationDF = OrganizationDF.withColumn("URL", concat(lit("https://api-stage.optum-epim-prod.net/api/epim/v1/detailOrganization/"), OrganizationDF["providerNpi"]))

display(practitionerDF)

display(OrganizationDF)

# COMMAND ----------

table_path3 = f"{COMMON_TABLE_PREFIX}_DetailPractitioner_requests"
table_path4 = f"{COMMON_TABLE_PREFIX}_Detailorganization_requests"
detailPractitionerDF.write.format("delta").mode("OverWrite").saveAsTable(table_path3)
detailOrganizationDF.write.format("delta").mode("OverWrite").saveAsTable(table_path4)

display(table_path3)
display(table_path4)

# COMMAND ----------

# MAGIC %md ##Detail Organization Responses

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

display(token)

# COMMAND ----------

import requests
import re
url_list = detailOrganizationDF.select("URL").rdd.flatMap(lambda x: x).collect()
detailOrganizationDFResponses = []
detailOrganizationDFResponseswithError = []
stringmessage = "The NPI entered is found to be associated with a Physician instead of an Organization. Please refine your search by OrgName/Address if available"

for x in url_list:
    api_endpoint_practioner = x
    api_headers = {
        "Content-Type": "application/json",
        "Accept": "application/json",
        "token": token
    }        
    api_request = requests.get(api_endpoint_practioner, headers=api_headers, timeout=30)     
    api_response_json = api_request.json()
     
    if 'total' in api_response_json:
        if api_response_json['total'] == 1:
            providerEpimId = api_response_json['entry'][1]['response']['outcome']['id']
            #NPI = api_request_json['entry'][1]['response']['outcome']['entry'][0]['resource']['identifier'][0]['value']
            NPI = x[-10:]
            detailOrganizationDFResponses.append((NPI, providerEpimId, x))
            api_response_json = {}
       # else:
        #    detailOrganizationDFResponses.append((NPI, None, x))
         #   detailOrganizationDFResponses
         #   api_response_json = {} 

    else:
        if (str(api_response_json['status']) == '404') and (re.search(stringmessage,api_response_json['message'])):
           # print(api_response_json['message'])
        #and str(api_response_json['message']) == 'The NPI entered is found to be associated with a Physician instead of an Organization. Please refine your search by OrgName/Address if available':
            NPI = x[-10:]
            endpoint = "https://api-stage.optum-epim-prod.net/api/epim/v1/detailPractitioner/"+NPI
            api_request = requests.get(endpoint, headers=api_headers, timeout=30)     
            api_response_jsonnew = api_request.json()
            print(endpoint)
            #print(api_response_jsonnew)
            if  'total' in api_response_jsonnew and api_response_jsonnew['total'] == 1:
                providerEpimId = api_response_jsonnew['entry'][1]['response']['outcome']['id']
                #NPI = api_request_json['entry'][1]['response']['outcome']['entry'][0]['resource']['identifier'][0]['value']
                NPI = x[-10:]
                detailOrganizationDFResponses.append((NPI, providerEpimId, endpoint))
                api_response_jsonnew = {}
            else:
                status = api_response_jsonnew['status']
                message = api_response_jsonnew['message']
                detailOrganizationDFResponseswithError.append((NPI,status,message,x))
                api_response_jsonnew = {}
        else:                    
            status = api_response_json['status']
            message = api_response_json['message']
            detailOrganizationDFResponseswithError.append((NPI,status,message,x))
            api_response_json = {}

# COMMAND ----------

# Responses with EPIM results to Delta table
OrganizationResponsesDF = spark.createDataFrame(detailOrganizationDFResponses,["NPI","providerEpimId","URL"])

detailOrganizationDFResponsesTablepath = f"{COMMON_TABLE_PREFIX}_detailOrganizationDFResponsesTable"
OrganizationResponsesDF.write.format("delta").mode("OverWrite").saveAsTable(detailOrganizationDFResponsesTablepath)

display(detailOrganizationDFResponsesTablepath)
display(OrganizationResponsesDF)

# COMMAND ----------

# Error responses to Delta table 
detailOrganizationDFResponseswithError = spark.createDataFrame(detailOrganizationDFResponseswithError,["NPI","status","message","URL"])
detailOrganizationDFResponseswithErrorTablepath = f"{COMMON_TABLE_PREFIX}_detailOrganizationDFResponseswithError"
detailOrganizationDFResponseswithError.write.format("delta").mode("OverWrite").saveAsTable(detailOrganizationDFResponseswithErrorTablepath)


# COMMAND ----------

# MAGIC %md ##DetailPractitioner Responses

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

import requests

detailPractitionerDFurl_list = detailPractitionerDF.select("URL").rdd.flatMap(lambda x: x).collect()
detailPractitionerDFResponses = []
detailPractitionerDFResponseswithError = []

for x in detailPractitionerDFurl_list:
    api_endpoint_practioner = x
    
    if api_endpoint_practioner is None:
        continue  # Skip the current iteration if URL is None
    
    api_headers = {
        "Content-Type": "application/json",
        "Accept": "application/json",
        "token": token
    }

    api_request = requests.get(api_endpoint_practioner, headers=api_headers, timeout=30)
    api_response_json = api_request.json()
    
    if 'total' in api_response_json:
        if api_response_json['total'] == 1:
            providerEpimId = api_response_json['entry'][1]['response']['outcome']['id']
            NPI = x[-10:]
            detailPractitionerDFResponses.append((NPI, providerEpimId, x))
            api_response_json = {}
        else:
            detailPractitionerDFResponses.append((NPI, None, x))
            api_response_json = {}
    else:
        NPI = x[-10:]
        status = api_response_json['status']
        message = api_response_json['message']
        detailPractitionerDFResponseswithError.append((NPI,status,message,x))
        api_response_json = {}

          
    

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from oipdi_provider_mastering.ucare_postpay_provider_weekly_33_1_detailorganizationdfresponseswitherror
# MAGIC where status =="200"
# MAGIC --where message like "The NPI entered is found to be associated with a Physician instead of an Organization. Please refine your search by OrgName/Address if available."

# COMMAND ----------

# Responses with EPIM results to Delta table
PractitionerResponsesDF= spark.createDataFrame(detailPractitionerDFResponses,["NPI","providerEpimId","URL"])
DetailPractitionerResponsesWithSuccess = f"{COMMON_TABLE_PREFIX}_DetailPractitionerResponsesTable"
PractitionerResponsesDF.write.format("delta").mode("OverWrite").saveAsTable(DetailPractitionerResponsesWithSuccess)


# COMMAND ----------

# Error responses to Delta table 
detailPractitionerDFResponseswithError= spark.createDataFrame(detailPractitionerDFResponseswithError,["NPI","status","message","URL"])
detailPractitionerDFResponseswithErrorTable = f"{COMMON_TABLE_PREFIX}_detailPractitionerDFResponseswithErrorTable"
detailPractitionerDFResponseswithError.write.format("delta").mode("OverWrite").saveAsTable(detailPractitionerDFResponseswithErrorTable)

# COMMAND ----------

# Combining both Practitioner and Organization results with EPIM ID to Delta table and passing it to mastering
FinalresponseDF = OrganizationResponsesDF.union(PractitionerResponsesDF)
FinalresponseDFTablepath = f"{COMMON_TABLE_PREFIX}_NewFinalresponses"
FinalresponseDF.write.format("delta").mode("overwrite").saveAsTable(FinalresponseDFTablepath)


# COMMAND ----------

# Combining both Practitioner and Organization results with error responses to Delta table and passing to search API for getting EPIM details 
FinalErrorresponseDF = detailOrganizationDFResponseswithError.union(detailPractitionerDFResponseswithError)
FinalresponseDFTablepath = f"{COMMON_TABLE_PREFIX}_NewFinalresponseswithError"
FinalErrorresponseDF.write.format("delta").mode("OverWrite").saveAsTable(FinalresponseDFTablepath)

# COMMAND ----------

#spark.sql("DROP TABLE IF EXISTS oipdi_provider_mastering.deltanew")
#spark.sql("DROP TABLE IF EXISTS oipdi_provider_mastering.detailorganizationdfresponses")
#spark.sql("DROP TABLE IF EXISTS oipdi_provider_mastering.detailpractitionerresponsestable")
#spark.sql("DROP TABLE IF EXISTS oipdi_provider_mastering.organization_requests")
#spark.sql("DROP TABLE IF EXISTS oipdi_provider_mastering.practitioner_requests")
#spark.sql("DROP TABLE IF EXISTS oipdi_provider_mastering.ucare_postpay_provider_weekly_33_1_detailorganizationdfresponseswitherror")
#spark.sql("DROP TABLE IF EXISTS oipdi_provider_mastering.ucare_postpay_provider_weekly_33_1_detailorganizationdfresponseswitherrortable")

# COMMAND ----------

# EPIM Search API when there is no NPI
# SAI 
from pyspark.sql.functions import concat, lit,expr,col

#practitionerDF=Deltarecords.filter("providerRoleCode = '01'")
#detailPractitionerDF = practitionerDF.withColumn("URL", concat(lit(""), practitionerDF["providerNpi"]))
       
OrganizationDF=Deltarecords.filter("providerRoleCode != '01'")
detailOrganizationDF = OrganizationDF.withColumn("URL", concat(lit("https://api.optum-epim-prod.net/api/epim/v1/searchOrganization/search?pageNumber=1"), OrganizationDF["providerNpi"]))

display(practitionerDF)

display(OrganizationDF)


# COMMAND ----------



# COMMAND ----------

import requests
import json
import pyspark.sql.functions as f
#read the error table and extract the name,tin,address,speciality and build pay load if the fields are not NULL

#EPIM Search API-{ Last Name/Org Name,First Name,TIN,Address,City,County,Zip,Specialty/Taxonomy Code,Prov Type } 

#Oauth Token Generation
tokenUrl = "https://epim-prod-api.auth.us-east-1.amazoncognito.com/oauth2/token"

tokenPayload = {
        "client_id": '710s7tm9nu62i12rdl2simbjj7', #dbutils.secrets.get("keyvault-managed", "oath-client-id"),
        "client_secret": '1pdeil82g1tnscmodf0srahu96pt8bchnm23gccr9uperib7id0p', #dbutils.secrets.get("keyvault-managed", "oath-client-secret"),
        "grant_type": "client_credentials"
    }

response = requests.post(tokenUrl, data=tokenPayload)
token = response.json()['access_token']
practendpoint = "https://api.optum-epim-prod.net/api/epim/v1/searchPractitioner/search?pageNumber=1"
orgendpoint = "https://api.optum-epim-prod.net/api/epim/v1/searchOrganization/search?pageNumber=1"

api_headers = {
        "Content-Type": "application/json",
        "Accept": "application/json",
        "token": token
    }  

# Extracting provider attributes from provider_table_withoutNPI table
provider_datawithoutNPIDF = spark.sql(f"SELECT provider.providerName.providerLastOrOrganizationName,provider.providerName.providerFirstName,provider.providerTin,provider.providerCorrespondence.providerStreetAddress1,provider.providerCorrespondence.providerCity,provider.providerCorrespondence.providerZipCode,provider.providerTaxonomy.providerNuccTaxonomyCode,provider.providerEntityType FROM {provider_table_withoutNPI} ")

providerwithnoNPIDFList = provider_datawithoutNPIDF.collect()

# function for building payload for practitioner or organization search api
def payload(parameters):
    filtered_params = [t for t in parameters if t['valueString'] != 'None']
    json_payload = {"resourceType":"Bundle","entry":{"resource":{"resourceType":"Parameters","parameter":filtered_params}}}
    return json_payload

# loop through the list of providers with no npi data
for json_str in providerwithnoNPIDFList:
    providerLastOrOrganizationName = None
    providerFirstName = None
    providerTin = None
    providerStreetAddress1 = None
    providerCity = None
    providerZipCode = None
    providerNuccTaxonomyCode = None
    providerRoleCode = None

    if 'providerLastOrOrganizationName' in json_str and json_str['providerLastOrOrganizationName'] != None:
        providerLastOrOrganizationName = json_str['providerLastOrOrganizationName'][0]

    if 'providerFirstName' in json_str  and json_str['providerFirstName'] != None:
        providerFirstName = json_str['providerFirstName'][0]
 
    if 'providerTin' in json_str:        
        providerTin = json_str['providerTin']

    if 'providerStreetAddress1' in json_str and json_str['providerStreetAddress1'] != None:
        providerStreetAddress1 = json_str['providerStreetAddress1'][0]
 
    if 'providerCity' in json_str and json_str['providerCity'] != None:
        providerCity = json_str['providerCity'][0]

    if 'providerZipCode' in json_str and json_str['providerZipCode'] != None:
        providerZipCode = json_str['providerZipCode'][0]

    if 'providerNuccTaxonomyCode' in json_str and json_str['providerNuccTaxonomyCode'] != None:
        providerNuccTaxonomyCode = json_str['providerNuccTaxonomyCode'][0]

    if 'providerRoleCode' in json_str and json_str['providerRoleCode'] != None:
        providerRoleCode = json_str['providerRoleCode']
        print(providerRoleCode)
    
    parameters = {"name":"OrgName","valueString":f"{providerLastOrOrganizationName}"},{"name":"FirstName","valueString":f"{providerFirstName}"},{"name":"TIN","valueString":f"{providerTin}"},{"name":"Line1","valueString":f"{providerStreetAddress1}"},{"name":"City","valueString":f"{providerCity}"},{"name":"PostalCode","valueString":f"{providerZipCode}"},{"name":"Taxonomy","valueString":f"{providerNuccTaxonomyCode}"}

    payload_data = payload(parameters)
    #payload_data = {'resourceType': 'Bundle', 'entry': {'resource': {'resourceType': 'Parameters', 'parameter': [{'name': 'OrgName', 'valueString': 'The Glasses Menagerie'}, {'name': 'Line1', 'valueString': '3142 HENNEPIN AVE'}, {'name': 'City', 'valueString': 'MINNEAPOLIS'}, {'name': 'PostalCode', 'valueString': '554082619'}]}}}


    if providerRoleCode == '01' :
        practitioner_search_response = requests.post(practendpoint, json=payload_data, headers=api_headers, timeout=60).json()
        if 'total' in practitioner_search_response:
            if practitioner_search_response['total'] == 1:
                epimid_extract = practitioner_search_response['entry'][1]['response']['outcome']['id']
                display("EPIM ID :" , epimid_extract)
    
    else: 
        organization_search_response = requests.post(orgendpoint, json=payload_data, headers=api_headers, timeout=60).json()
        if 'total' in organization_search_response:
            if organization_search_response['total'] == 1:
                epimid_extract = organization_search_response['entry'][1]['response']['outcome']['id']
                display("EPIM ID :" , epimid_extract)
 


# COMMAND ----------

   ## ------------rough work ------------



    providerLastOrOrganizationName = None
    providerFirstName = None
    providerTin = None
    providerStreetAddress1 = None
    providerCity = None
    providerZipCode = None
    providerNuccTaxonomyCode = None
    providerEntityType = None
    print(json_str)   


    if 'providerName' in json_str and json_str['providerName']:
        if 'providerLastOrOrganizationName' in json_str['providerName'][0] and json_str['providerName'][0]['providerLastOrOrganizationName']:
            providerLastOrOrganizationName = json_str['providerName'][0]['providerLastOrOrganizationName']
            #print(providerLastOrOrganizationName)
    if 'providerName' in json_str and json_str['providerName']:
        if 'providerFirstName' in json_str['providerName'][0] and json_str['providerName'][0]['providerFirstName']:
            providerFirstName = json_str['providerName'][0]['providerFirstName']
            #print(providerFirstName)
    if json_str['providerTin'] not in json_str:
        providerTin = json_str['providerTin']
       # print(providerTin)
    if 'providerCorrespondence' in json_str and json_str['providerCorrespondence']:
        if 'providerStreetAddress1' in json_str['providerCorrespondence'][0] and json_str['providerCorrespondence'][0]['providerStreetAddress1']:
            providerStreetAddress1 = json_str['providerCorrespondence'][0]['providerStreetAddress1']
          #  print(providerStreetAddress1)       
    if 'providerCorrespondence' in json_str and json_str['providerCorrespondence']:
        if 'providerCity' in json_str['providerCorrespondence'][0] and json_str['providerCorrespondence'][0]['providerCity']:
            providerCity = json_str['providerCorrespondence'][0]['providerCity']
          #  print(providerCity)
    if 'providerCorrespondence' in json_str and json_str['providerCorrespondence']:
        if 'providerZipCode' in json_str['providerCorrespondence'][0] and json_str['providerCorrespondence'][0]['providerZipCode']:
            providerZipCode = json_str['providerCorrespondence'][0]['providerZipCode']
         #   print(providerZipCode)
    if 'providerTaxonomy' in json_str and json_str['providerTaxonomy']:
        if 'providerNuccTaxonomyCode' in json_str['providerTaxonomy'][0] and json_str['providerTaxonomy'][0]['providerNuccTaxonomyCode']:
            providerNuccTaxonomyCode = json_str['providerTaxonomy'][0]['providerNuccTaxonomyCode']
         #   print(providerNuccTaxonomyCode)
    if 'providerEntityType' in json_str and json_str['providerEntityType']:
        providerEntityType = json_str['providerEntityType']
       # print(providerEntityType)
    
    parameters = {"name":"OrgName","valueString":f"{providerLastOrOrganizationName}"},{"name":"FirstName","valueString":f"{providerFirstName}"},{"name":"Line1","valueString":f"{providerStreetAddress1}"},{"name":"City","valueString":f"{providerCity}"},{"name":"PostalCode","valueString":f"{providerZipCode}"},{"name":"Taxonomy","valueString":f"{providerNuccTaxonomyCode}"}
   
   
   
   
   def payload(parameters):
        return  {"resourceType":"Bundle","entry":{"resource":{"resourceType":"Parameters","parameter":[parameters]}}}
        
    #Post request to EPIM Search apis
    # Matching rules 

    # 1. Last/Org Name + TIN + Zip
 
    if 'None' not in providerLastOrOrganizationName and providerTin and providerZipCode:

        parameters = {"name":"OrgName","valueString":f"{providerLastOrOrganizationName}"},{"name":"TAX","valueString":f"{providerTin}"},{"name":"PostalCode","valueString":f"{providerZipCode}"}
        payload_data = payload(parameters)

        practitioner_search_request = requests.post(practendpoint, json=payload_data, headers=api_headers, timeout=30).json()
        if practitioner_search_request['message'] == 'Provider was not found':
            organization_search_request = requests.post(orgendpoint, json=payload_data, headers=api_headers, timeout=30).json()
            display(organization_search_request)

    # 2. Last/Org Name + First Name + Address + City + Zip + Prov Type

    elif 'None' not in providerLastOrOrganizationName and providerFirstName and providerStreetAddress1 and providerCity and providerZipCode and providerEntityType  :

        parameters = {"name":"OrgName","valueString":f"{providerLastOrOrganizationName}"},{"name":"FirstName","valueString":f"{providerFirstName}"},{"name":"Line1","valueString":f"{providerStreetAddress1}"},{"name":"City","valueString":f"{providerCity}"},{"name":"PostalCode","valueString":f"{providerZipCode}"},{"name":"Type","valueString":f"{providerEntityType}"}
        payload_data = payload(parameters)

        practitioner_search_request = requests.post(practendpoint, json=payload_data, headers=api_headers, timeout=30).json()
        if practitioner_search_request['message'] == 'Provider was not found':
            organization_search_request = requests.post(orgendpoint, json=payload_data, headers=api_headers, timeout=30).json()
            display(organization_search_request)
        
    # 3.Last/Org Name + First Name + Address+City + Zip + Taxonomy

    elif 'None' not in providerLastOrOrganizationName and providerFirstName and providerStreetAddress1 and providerCity and providerZipCode and providerNuccTaxonomyCode  :

        parameters = {"name":"OrgName","valueString":f"{providerLastOrOrganizationName}"},{"name":"FirstName","valueString":f"{providerFirstName}"},{"name":"Line1","valueString":f"{providerStreetAddress1}"},{"name":"City","valueString":f"{providerCity}"},{"name":"PostalCode","valueString":f"{providerZipCode}"},{"name":"Taxonomy","valueString":f"{providerNuccTaxonomyCode}"}
        payload_data = payload(parameters)

        practitioner_search_request = requests.post(practendpoint, json=payload_data, headers=api_headers, timeout=30).json()
        if practitioner_search_request['message'] == 'Provider was not found':
            organization_search_request = requests.post(orgendpoint, json=payload_data, headers=api_headers, timeout=30).json()
            display(organization_search_request)
    
    # 4.Last/Org Name + First Name + Address + City + Zip

    elif 'None' not in providerLastOrOrganizationName and providerFirstName and providerStreetAddress1 and providerCity and providerZipCode  :

        parameters = {"name":"OrgName","valueString":f"{providerLastOrOrganizationName}"},{"name":"FirstName","valueString":f"{providerFirstName}"},{"name":"Line1","valueString":f"{providerStreetAddress1}"},{"name":"City","valueString":f"{providerCity}"},{"name":"PostalCode","valueString":f"{providerZipCode}"}
        payload_data = payload(parameters)

        practitioner_search_request = requests.post(practendpoint, json=payload_data, headers=api_headers, timeout=30).json()
        if practitioner_search_request['message'] == 'Provider was not found':
            organization_search_request = requests.post(orgendpoint, json=payload_data, headers=api_headers, timeout=30).json()
            display(organization_search_request)
    
    # 5.Last/Org Name + First Name + City + Zip

    elif 'None' not in providerLastOrOrganizationName and providerFirstName and providerCity and providerZipCode :

        parameters = {"name":"OrgName","valueString":f"{providerLastOrOrganizationName}"},{"name":"FirstName","valueString":f"{providerFirstName}"},{"name":"City","valueString":f"{providerCity}"},{"name":"PostalCode","valueString":f"{providerZipCode}"}
        payload_data = payload(parameters)

        practitioner_search_request = requests.post(practendpoint, json=payload_data, headers=api_headers, timeout=30).json()
        if practitioner_search_request['message'] == 'Provider was not found':
            organization_search_request = requests.post(orgendpoint, json=payload_data, headers=api_headers, timeout=30).json()
            display(organization_search_request)
    
    # 6.Last/Org Name

    elif 'None' not in providerLastOrOrganizationName :

        parameters = {"name":"OrgName","valueString":f"{providerLastOrOrganizationName}"}
        payload_data = payload(parameters)

        practitioner_search_request = requests.post(practendpoint, json=payload_data, headers=api_headers, timeout=30).json()
        if practitioner_search_request['message'] == 'Provider was not found':
            organization_search_request = requests.post(orgendpoint, json=payload_data, headers=api_headers, timeout=30).json()
            display(organization_search_request)



# COMMAND ----------

# EPIM Search API when there is no NPI - SAI 

import requests
import json
import pyspark.sql.functions as f
from pyspark.sql.types import StructType, StructField, StringType


#Oauth Token Generation

tokenUrl = "https://epim-prod-api.auth.us-east-1.amazoncognito.com/oauth2/token"
tokenPayload = {
        "client_id": '710s7tm9nu62i12rdl2simbjj7', #dbutils.secrets.get("keyvault-managed", "oath-client-id"),
        "client_secret": '1pdeil82g1tnscmodf0srahu96pt8bchnm23gccr9uperib7id0p', #dbutils.secrets.get("keyvault-managed", "oath-client-secret"),
        "grant_type": "client_credentials"
    }
response = requests.post(tokenUrl, data=tokenPayload)
token = response.json()['access_token']

#EPIM Search APIs-
practendpoint = "https://api.optum-epim-prod.net/api/epim/v1/searchPractitioner/search?pageNumber=1"
orgendpoint = "https://api.optum-epim-prod.net/api/epim/v1/searchOrganization/search?pageNumber=1"

api_headers = {
        "Content-Type": "application/json",
        "Accept": "application/json",
        "token": token
    }  
# Extracting provider attributes { Last Name/Org Name,First Name,TIN,Address,City,Zip,Specialty/Taxonomy Code,Prov Type }  from provider_table_withoutNPI table

provider_datawithoutNPIDF = spark.sql(f"SELECT provider.providerName.providerLastOrOrganizationName,provider.providerName.providerFirstName,provider.providerTin,provider.providerCorrespondence.providerStreetAddress1,provider.providerCorrespondence.providerCity,provider.providerCorrespondence.providerZipCode,provider.providerTaxonomy.providerNuccTaxonomyCode,provider.providerRoleCode,provider.providerClientId FROM {provider_table_withoutNPI} ")

providerwithnoNPIDFList = provider_datawithoutNPIDF.collect()

# function for building payload for practitioner or organization search api
def payload(parameters):
    filtered_params = [t for t in parameters if t['valueString'] != 'None']
    json_payload = {"resourceType":"Bundle","entry":{"resource":{"resourceType":"Parameters","parameter":filtered_params}}}
    return json_payload


# Extract Identifier values from response        
def extract_identifier_value(identifiers, code):
    for identifier in identifiers:
        # Check if 'type' and 'coding' keys exist and if the code matches
        if 'type' in identifier and 'coding' in identifier['type']:
            for coding in identifier['type']['coding']:
                if coding.get('code') == code:
                    return identifier.get('value')
    return None
    
# Extract Speciality values from response   
def extract_speciality_value(specialities, system):
    for specialty in specialities:
        # Check if 'type' and 'coding' keys exist and if the code matches
        if 'coding' in specialty :
            for coding in specialty['coding']:
                if coding.get('system') == system:
                    return identifier.get('code')
    return None

# Matching Rules

def matching_rules(providerLastOrOrganizationName, providerFirstName, providerTin, providerStreetAddress1, providerCity, providerZipCode,providerRoleCode, search_response):
    epimid_extract = None
    npi_extract = None
    # Check if 'entry' key exists in search_response
    if 'entry' not in search_response:
        #print("no data found in search api response")
        return (epimid_extract, npi_extract)  # Return None values if 'entry' is not found
    for data in search_response['entry'][1:]: 
        # if total responses is only 1 
        if 'total' in search_response and search_response['total'] == 1 :
            epimid_extract = data['response']['outcome']['id']            
            for data1 in data['response']['outcome']['entry']:
                # provider type Org
                if 'resourceType' in data1['resource'] and data1['resource']['resourceType'] == 'Organization' :
                    npi_extract =  extract_identifier_value(data1['resource']['identifier'], 'NPI')
                else :
                    npi_extract =  extract_identifier_value(data1['resource']['identifier'], 'NPI')
                break
        # if total responses are more than 1
        else : 
            for data1 in data['response']['outcome']['entry']:
                # Provider type Org
                if 'resourceType' in data1['resource'] and data1['resource']['resourceType'] == 'Organization' :
                # Matching rule 1 : Last/Org Name + Zip + TIN 
                    if providerLastOrOrganizationName != None and providerZipCode != None and providerTin != None :
                        if 'name' in data1['resource'] and (data1['resource']['name'].lower() == providerLastOrOrganizationName.lower()) :
                            if extract_identifier_value(data1['resource']['identifier'], 'TAX') == providerTin :                            
                                if isinstance(data1['resource']['address'], list):
                                    for address in data1['resource']['address'] :
                                        if (address['postalCode'] == providerZipCode) :
                                            #epimid_extract =  extract_identifier_value(data1['resource']['identifier'], 'UHGLTK')
                                            epimid_extract = data['response']['outcome']['id']
                                            npi_extract =  extract_identifier_value(data1['resource']['identifier'], 'NPI')
                                            
                                            break
                                else:
                                    if (data1['resource']['address']['postalCode'] == providerZipCode) :
                                        #epimid_extract =  extract_identifier_value(data1['resource']['identifier'], 'UHGLTK')
                                        epimid_extract = data['response']['outcome']['id']
                                        npi_extract =  extract_identifier_value(data1['resource']['identifier'], 'NPI')
                                        
                                    
                # Matching rule 2 : Last/Org Name + Address + City + Zip
                    elif providerLastOrOrganizationName != None and providerStreetAddress1 != None and providerCity != None and providerZipCode != None :  
                        if 'name' in data1['resource'] and (data1['resource']['name'].lower() == providerLastOrOrganizationName.lower()) :
                            if isinstance(data1['resource']['address'], list) :
                                    for address in data1['resource']['address'] :
                                        if (address['line'][0].lower() == providerStreetAddress1.lower()) :
                                            if (address['city'].lower() == providerCity.lower()) :
                                                if (address['postalCode'] == providerZipCode) :
                                                    #epimid_extract =  extract_identifier_value(data1['resource']['identifier'], 'UHGLTK')
                                                    epimid_extract = data['response']['outcome']['id']
                                                    npi_extract =  extract_identifier_value(data1['resource']['identifier'], 'NPI')
                                                    
                                                    break
                        else:
                            if ('line' in data1['resource']['address'] and data1['resource']['address']['line'][0].lower() == providerStreetAddress1.lower()) :
                                if (data1['resource']['address']['postalCode'] == providerZipCode) :
                                    #epimid_extract =  extract_identifier_value(data1['resource']['identifier'], 'UHGLTK')
                                    epimid_extract = data['response']['outcome']['id']
                                    npi_extract =  extract_identifier_value(data1['resource']['identifier'], 'NPI')
                                    
                                        
                # Matching rule 3 : Last/Org Name + City + Zip
                    elif providerLastOrOrganizationName != None and providerCity != None and providerZipCode != None : 
                        if 'name' in data1['resource'] and (data1['resource']['name'].lower() == providerLastOrOrganizationName.lower()):
                            if isinstance(data1['resource']['address'], list):
                                for address in data1['resource']['address'] :
                                    if (address['city'].lower() == providerCity.lower()) :
                                        if (address['postalCode'] == providerZipCode) :
                                            #epimid_extract =  extract_identifier_value(data1['resource']['identifier'], 'UHGLTK')
                                            epimid_extract = data['response']['outcome']['id']
                                            npi_extract =  extract_identifier_value(data1['resource']['identifier'], 'NPI')
                                            break
                            else:
                                if (data1['resource']['address']['city'].lower() == providerCity.lower()) :
                                    if (data1['resource']['address']['postalCode'] == providerZipCode) :
                                        #epimid_extract =  extract_identifier_value(data1['resource']['identifier'], 'UHGLTK')
                                        epimid_extract = data['response']['outcome']['id']
                                        npi_extract =  extract_identifier_value(data1['resource']['identifier'], 'NPI')
                                        

                # provider type pract                        
                else :
                    # 1. Last/Org Name + First Name + + TIN + Zip
                    if providerLastOrOrganizationName != None and providerFirstName != None and providerZipCode != None and providerTin != None :
                        if 'name' in data1['resource'] and ((data1['resource']['name'][0]['family']).lower() == providerLastOrOrganizationName.lower()) and ((data1['resource']['name'][0]['given'][0]).lower() == providerFirstName.lower()) :
                            if 'address' in data1['resource'] and data1['resource']['address']['postalCode'] == providerZipCode:
                                 if extract_identifier_value(data1['resource']['identifier'], 'TAX') == providerTin:
                                    epimid_extract = data['response']['outcome']['id']
                                    npi_extract =  extract_identifier_value(data1['resource']['identifier'], 'NPI')
                                    

                    # 2. Last/Org Name + First Name + Address + City + Zip 
                    elif providerLastOrOrganizationName != None and providerFirstName != None and providerStreetAddress1 != None and providerCity != None and providerZipCode != None :
                        if 'name' in data1['resource'] and ((data1['resource']['name'][0]['family']).lower() == providerLastOrOrganizationName.lower()) and ((data1['resource']['name'][0]['given'][0]).lower() == providerFirstName.lower()) :
                            if 'address' in data1['resource'] and data1['resource']['address']['line'][0].lower() == providerStreetAddress1.lower() :
                                if 'city' in data1['resource']['address'] and data1['resource']['address']['city'].lower() == providerCity.lower():
                                    if 'postalCode' in data1['resource']['address'] and data1['resource']['address']['postalCode'] == providerZipCode:
                                        if extract_identifier_value(data1['resource']['identifier'], 'TAX') == providerTin:
                                            epimid_extract = data['response']['outcome']['id']
                                            npi_extract =  extract_identifier_value(data1['resource']['identifier'], 'NPI')
                                            

                    # 3. Last/Org Name + First Name + Address + City + Zip + Taxonomy
                    elif providerLastOrOrganizationName != None and providerFirstName != None and providerStreetAddress1 != None and providerCity != None and providerZipCode != None and providerNuccTaxonomyCode != None:
                        if 'name' in data1['resource'] and ((data1['resource']['name'][0]['family']).lower() == providerLastOrOrganizationName.lower()) and ((data1['resource']['name'][0]['given'][0]).lower() == providerFirstName.lower()) :
                            if 'address' in data1['resource'] and data1['resource']['address']['line'][0].lower() == providerStreetAddress1.lower() :
                                if 'city' in data1['resource']['address'] and data1['resource']['address']['city'].lower() == providerCity.lower():
                                    if 'postalCode' in data1['resource']['address'] and data1['resource']['address']['postalCode'] == providerZipCode:
                                        if extract_specialty_value(data1['resource']['specialty'], 'NUCC') == providerNuccTaxonomyCode:
                                            epimid_extract = data['response']['outcome']['id']
                                            npi_extract =  extract_identifier_value(data1['resource']['identifier'], 'NPI')
                                            

                    # 4. Last/Org Name + First Name + City + Zip
                    elif providerLastOrOrganizationName != None and providerFirstName != None and providerCity != None and providerZipCode != None :
                        if 'name' in data1['resource'] and ((data1['resource']['name'][0]['family']).lower() == providerLastOrOrganizationName.lower()) and ((data1['resource']['name'][0]['given'][0]).lower() == providerFirstName.lower()) :
                            if 'city' in data1['resource']['address'] and data1['resource']['address']['city'].lower() == providerCity.lower():
                                if 'postalCode' in data1['resource']['address'] and data1['resource']['address']['postalCode'] == providerZipCode:
                                    epimid_extract = data['response']['outcome']['id']
                                    npi_extract =  extract_identifier_value(data1['resource']['identifier'], 'NPI')
                                    
    return (epimid_extract,npi_extract)

# list and schema for saving epim search api request and response to table
combined_data_list = []
schema = StructType([
    StructField("request_payload", StringType(), True),
    StructField("response", StringType(), True),
    StructField("EPIM_ID", StringType(), True),
    StructField("NPI_ID", StringType(), True)
])
# loop through the list of providers with no npi data
for json_str in providerwithnoNPIDFList:
    providerLastOrOrganizationName = None
    providerFirstName = None
    providerTin = None
    providerStreetAddress1 = None
    providerCity = None
    providerZipCode = None
    providerNuccTaxonomyCode = None
    providerRoleCode = None
    providerClientId = None
    epim_id = None
    npi_id = None

    if 'providerLastOrOrganizationName' in json_str and json_str['providerLastOrOrganizationName'] != None:
        providerLastOrOrganizationName = json_str['providerLastOrOrganizationName'][0]

    if 'providerFirstName' in json_str  and json_str['providerFirstName'] != None:
        providerFirstName = json_str['providerFirstName'][0]
 
    if 'providerTin' in json_str:        
        providerTin = json_str['providerTin']

    if 'providerStreetAddress1' in json_str and json_str['providerStreetAddress1'] != None:
        providerStreetAddress1 = json_str['providerStreetAddress1'][0]
 
    if 'providerCity' in json_str and json_str['providerCity'] != None:
        providerCity = json_str['providerCity'][0]

    if 'providerZipCode' in json_str and json_str['providerZipCode'] != None:
        providerZipCode = json_str['providerZipCode'][0]

    if 'providerNuccTaxonomyCode' in json_str and json_str['providerNuccTaxonomyCode'] != None:
        providerNuccTaxonomyCode = json_str['providerNuccTaxonomyCode'][0]

    if 'providerRoleCode' in json_str and json_str['providerRoleCode'] != None:
        providerRoleCode = json_str['providerRoleCode']
    
    if 'providerClientId' in json_str and json_str['providerClientId'] != None:
        providerClientId = json_str['providerClientId']

    
    org_parameters = {"name":"OrgName","valueString":f"{providerLastOrOrganizationName}"},{"name":"FirstName","valueString":f"{providerFirstName}"},{"name":"TIN","valueString":f"{providerTin}"},{"name":"Line1","valueString":f"{providerStreetAddress1}"},{"name":"City","valueString":f"{providerCity}"},{"name":"PostalCode","valueString":f"{providerZipCode}"},{"name":"Taxonomy","valueString":f"{providerNuccTaxonomyCode}"}

    pract_parameters = {"name":"FirstName","valueString":f"{providerFirstName}"},{"name":"LastName","valueString":f"{providerLastOrOrganizationName}"},{"name":"TIN","valueString":f"{providerTin}"},{"name":"Line1","valueString":f"{providerStreetAddress1}"},{"name":"City","valueString":f"{providerCity}"},{"name":"PostalCode","valueString":f"{providerZipCode}"},{"name":"Taxonomy","valueString":f"{providerNuccTaxonomyCode}"}


    if providerRoleCode == '01' :
        payload_data_p = payload(pract_parameters)
        practitioner_search_response = requests.post(practendpoint, json=payload_data_p, headers=api_headers, timeout=60).json()            

        epim_id,npi_id = matching_rules(providerLastOrOrganizationName, providerFirstName, providerTin, providerStreetAddress1, providerCity, providerZipCode,providerRoleCode, practitioner_search_response)
        #print(epim_id ,'  ' , npi_id)

        combined_data = {"request_payload": json.dumps(payload_data_p), "response": json.dumps(practitioner_search_response), "EPIM_ID" : epim_id, "NPI_ID" : npi_id}
        # Append the combined data to the list
        combined_data_list.append((combined_data))

        masteredProviderHistoryData = spark.sql(f"SELECT * FROM oipdi_provider_mastering.ucare_mastered_provider_history") 
        #masteredProviderHistoryData.createOrReplaceTempView("masteredProviderHistoryData")
        MasteredHistoryData_df = spark.sql(f"SELECT * from  masteredProviderHistoryData WHERE providerClientId = '{providerClientId}'")

        if MasteredHistoryData_df.count() == 0 and epim_id != None  and npi_id  != None :
            InsertMasteredHistoryData = spark.sql(f"""INSERT into oipdi_provider_mastering.ucare_mastered_provider_history (providerClientId, providerNpi,providerEpimId,providerRoleCode,correlationId,providerNuccTaxonomyCode,providerLastOrOrganizationName, providerFirstName, providerTin, providerStreetAddress1, providerCity, providerZipCode) VALUES ('{providerClientId}','{npi_id}','{epim_id}','{providerRoleCode}','1','{providerNuccTaxonomyCode}',"{providerLastOrOrganizationName}","{providerFirstName}",'{providerTin}','{providerStreetAddress1}','{providerCity}','{providerZipCode}')""")

        elif epim_id != None and npi_id  != None :
            UpdateMasteredHistoryData = spark.sql(f"""UPDATE oipdi_provider_mastering.ucare_mastered_provider_history 
            SET providerNuccTaxonomyCode = '{providerNuccTaxonomyCode}',
            providerLastOrOrganizationName = "{providerLastOrOrganizationName}",
            providerFirstName = "{providerFirstName}",
            providerTin = '{providerTin}',
            providerStreetAddress1 = '{providerStreetAddress1}',
            providerCity = '{providerCity}',
            providerZipCode = '{providerZipCode}'  
            WHERE providerClientId = '{providerClientId}'""")
    else: 
        payload_data_o = payload(org_parameters)
        organization_search_response = requests.post(orgendpoint, json=payload_data_o, headers=api_headers, timeout=60).json()
        epim_id,npi_id = matching_rules(providerLastOrOrganizationName, providerFirstName, providerTin, providerStreetAddress1, providerCity, providerZipCode,providerRoleCode, organization_search_response)
        #print(epim_id ,'  ' , npi_id)
        combined_data = {"request_payload":  json.dumps(payload_data_o), "response": json.dumps(organization_search_response), "EPIM_ID" : epim_id, "NPI_ID" : npi_id}
        # Append the combined data to the list
        combined_data_list.append((combined_data))

        masteredProviderHistoryData = spark.sql(f"SELECT * FROM oipdi_provider_mastering.ucare_mastered_provider_history") 
        #masteredProviderHistoryData.createOrReplaceTempView("masteredProviderHistoryData")
        MasteredHistoryData_df = spark.sql(f"SELECT * from  masteredProviderHistoryData WHERE providerClientId = '{providerClientId}'")

        if MasteredHistoryData_df.count() == 0 and epim_id != None  and npi_id  != None :
            InsertMasteredHistoryData = spark.sql(f"""INSERT into oipdi_provider_mastering.ucare_mastered_provider_history (providerClientId, providerNpi,providerEpimId,providerRoleCode,correlationId,providerNuccTaxonomyCode,providerLastOrOrganizationName, providerFirstName, providerTin, providerStreetAddress1, providerCity, providerZipCode) VALUES ('{providerClientId}','{npi_id}','{epim_id}','{providerRoleCode}','1','{providerNuccTaxonomyCode}',"{providerLastOrOrganizationName}","{providerFirstName}",'{providerTin}','{providerStreetAddress1}','{providerCity}','{providerZipCode}')""")

        elif epim_id != None  and npi_id  != None :
            UpdateMasteredHistoryData = spark.sql(f"""UPDATE oipdi_provider_mastering.ucare_mastered_provider_history 
            SET providerNuccTaxonomyCode = '{providerNuccTaxonomyCode}',
            providerLastOrOrganizationName = "{providerLastOrOrganizationName}",
            providerFirstName = "{providerFirstName}",
            providerTin = '{providerTin}',
            providerStreetAddress1 = '{providerStreetAddress1}',
            providerCity = '{providerCity}',
            providerZipCode = '{providerZipCode}'  
            WHERE providerClientId = '{providerClientId}'""")

# Convert the list of combined data into a DataFrame
#spark_combined_data_df = spark.createDataFrame(combined_data_list, schema=schema)

#provider_searchapi_req_res = f"{COMMON_TABLE_PREFIX}_postpay_searchapi_req_res"
#spark_combined_data_df.write.format("delta").mode("OverWrite").saveAsTable(provider_searchapi_req_res)




