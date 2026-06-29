# Databricks notebook source
# DBTITLE 1,Crosswalk Test
# MAGIC %scala
# MAGIC import org.apache.spark.sql._;import org.apache.spark.sql.types._;import org.apache.spark.sql.functions._;import net.liftweb.json._;import com.optum.ivm.DataReader._;import com.optum.ivm.components.DataTransformer._;import com.optum.ivm.DataWriter._
# MAGIC
# MAGIC val T = "{\"alias\":\"🧪\",\"functionName\":\"dataTransformation\",\"functionParameters\":{\"columnArray\":\""; 
# MAGIC val E = "\",\"queryExpression\":\""
# MAGIC //val cId="1731445310";val runId="1"
# MAGIC
# MAGIC val Raw = DataReader.readDataObject(DataReader.parseDataObject(s"""{
# MAGIC     "filePath":"abfss://uhcmcaid@dlsoipdimaintest2.dfs.core.windows.net/Provider_Extract/Provider_Data_Extract_VA/1735229138636/",
# MAGIC     "fileType":"csv","mappingPath":"","name":"PRV","typeParameters":{
# MAGIC     "header":"true","delimiter":",","dataSourceColumnName":"Data_Source"
# MAGIC }}"""), spark)
# MAGIC ////.distinct()
# MAGIC
# MAGIC
# MAGIC val Transformations = s"""{"dataObjects":[
# MAGIC {"alias":"🐗","functionName":"sqlExpressionOnColumns","functionParameters":{"queryExpression":"CASE WHEN TRIM(`colName`) = '' THEN CAST(NULL AS STRING) ELSE TRIM(`colName`) END as `colName`"}},
# MAGIC
# MAGIC     {
# MAGIC       "alias":"UHC_MCAID_CODE",
# MAGIC       "functionName":"joinData",
# MAGIC       "functionParameters":{
# MAGIC         "mapFilePath":"abfss://uhcmcaid@dlsoipdimaintest2.dfs.core.windows.net/Configuration_Tables/Provider/UHC_MCAID_SEPC_CODE_CROSSWALK.csv",
# MAGIC         "fileType":"csv",
# MAGIC         "header":"true",
# MAGIC         "sep":",",
# MAGIC         "joinType":"left",
# MAGIC         "joinOnSameColumnNames":"false",
# MAGIC         "joinLeftColArray":"TYPE_OR_SPEC_CODE",
# MAGIC         "joinRightColArray":"UHC_MCAID_CODE"
# MAGIC         }
# MAGIC     },
# MAGIC     {
# MAGIC         "alias": "UHC_MCAID_CODE_Rank",
# MAGIC         "functionName": "dataTransformation",
# MAGIC         "functionParameters": {
# MAGIC           "columnArray": "UHC_MCAID_CODE_Rank",
# MAGIC           "queryExpression": "CASE WHEN UHC_MCAID_CODE is not null THEN 1 WHEN TYPE_OR_SPEC_CODE is null and UHC_MCAID_CODE is null THEN null ELSE 2 END"
# MAGIC         }
# MAGIC     },
# MAGIC ]}
# MAGIC """
# MAGIC val Native = com.optum.ivm.components.DataTransformer.DataTransformer.performTransformations(spark, Raw, com.optum.ivm.components.DataTransformer.DataTransformer.parseDataObject(Transformations))
# MAGIC
# MAGIC
# MAGIC //val filteredNative= Native.where($"MEMB_DIM_ID" === "95386587")
# MAGIC //display(filteredNative)
# MAGIC
# MAGIC
# MAGIC
# MAGIC
# MAGIC //val Leaf = com.optum.ivm.components.DataTransformer.DataTransformer.performTransformations(spark, Native, com.optum.ivm.components.DataTransformer.DataTransformer.parseDataObject(dbutils.fs.head("dbfs:/mnt/dvu/Configs/common/Mem_Leaf.json")))
# MAGIC
# MAGIC //val filteredLeaf= Leaf.where($"MEMB_DIM_ID" === "102259439")
# MAGIC //display(filteredLeaf)
# MAGIC
# MAGIC display(Native)

# COMMAND ----------

# DBTITLE 1,JSONLeaf Test
parquet_df = spark.read.parquet("/mnt/dvu/Data/uhcmcaid/provider-monthly/TN/1735323236941/1/JSONLeaf.parquet/*")
parquet_df.display()

parquet_df.createOrReplaceTempView("ProvJSONLeaf")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT RECTYPE,providerClientId,providerSpecialtyCode05 FROM ProvJSONLeaf WHERE providerSpecialtyCode05 IS NOT NULL OR providerSpecialtyCode05 != ''

# COMMAND ----------

# DBTITLE 1,CLAM RAW TEST
RAW_df = spark.read.option("header","true").csv("abfss://raw-data@dlsoipdirawtest2.dfs.core.windows.net/uhcmcaid/2025-08-08/postpay-claim-weekly/Claim_Extract_FL/1754662747367/part-00000-tid-3015154238296058304-936efb62-e737-43ba-8a6c-28ced2337563-7066-1-c000.csv")
RAW_df.display()
RAW_df.createOrReplaceTempView("RAW")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) from(
# MAGIC   (select distinct claim_iD, SUB_LINE_CODE FROM raw 
# MAGIC where claim_id IN 
# MAGIC (SELECT DISTINCT CLAIM_ID  FROM RAW WHERE SUB_LINE_CODE = 'R'))
# MAGIC order by 1) 

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(distinct CLAIM_ID)  FROM RAW

# COMMAND ----------

# DBTITLE 1,CLAIM JSON TEST
JSON_df = spark.read.json("abfss://uhcmcaid-fl@dlsoipdicdmtest2.dfs.core.windows.net/postpay-claim-weekly/1754662747367/1/json/")
JSON_df.display()

JSON_df.createOrReplaceTempView("JSON")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) FROM JSON

# COMMAND ----------

# DBTITLE 1,JSON Field test
# MAGIC %sql
# MAGIC SELECT COUNT(DISTINCT payerClaimAdjudication) FROM JSON

# COMMAND ----------

# DBTITLE 1,CDM Test
JSON_df = spark.read.json("abfss://uhcmcaid-tn@dlsoipdicdmtest2.dfs.core.windows.net/provider-monthly/1735323236941/1/uhcmcaid-tn_cdm_provider.Json/")
JSON_df.display()

JSON_df.createOrReplaceTempView("ProvJSON")

# COMMAND ----------

# DBTITLE 1,Provider transformation Test
# MAGIC %scala
# MAGIC import org.apache.spark.sql._;import org.apache.spark.sql.types._;import org.apache.spark.sql.functions._;import net.liftweb.json._;import com.optum.ivm.DataReader._;import com.optum.ivm.components.DataTransformer._;import com.optum.ivm.DataWriter._
# MAGIC
# MAGIC val T = "{\"alias\":\"🧪\",\"functionName\":\"dataTransformation\",\"functionParameters\":{\"columnArray\":\""; 
# MAGIC val E = "\",\"queryExpression\":\""
# MAGIC //val cId="1731445310";val runId="1"
# MAGIC
# MAGIC
# MAGIC
# MAGIC val Raw = DataReader.readDataObject(DataReader.parseDataObject(s"""{
# MAGIC     "filePath":"abfss://raw-data@dlsoipdirawtest2.dfs.core.windows.net/uhcmcaid/2025-03-07/provider-monthly/Provider_Extract_PA/part-00000-tid-1185631529458456746-d200ca15-fcf1-425a-a6ca-c26c53f6035c-109211-1-c000.csv",
# MAGIC     "fileType":"csv","mappingPath":"","name":"PRV","typeParameters":{
# MAGIC     "header":"true","delimiter":",","dataSourceColumnName":"Data_Source"
# MAGIC }}"""), spark)
# MAGIC ////.distinct()
# MAGIC
# MAGIC
# MAGIC val Transformations = s"""{"dataObjects":[
# MAGIC {"alias":"🐗","functionName":"sqlExpressionOnColumns","functionParameters":{"queryExpression":"CASE WHEN TRIM(`colName`) = '' THEN CAST(NULL AS STRING) ELSE TRIM(`colName`) END as `colName`"}},
# MAGIC
# MAGIC
# MAGIC     {
# MAGIC       "alias": "SmartDB-to-cdm.provider.providerDemographic.providerGender",
# MAGIC       "functionName": "dataTransformation",
# MAGIC       "functionParameters": {
# MAGIC         "columnArray": "providerGender",
# MAGIC         "queryExpression": "cast (null as string)"
# MAGIC       }
# MAGIC     },
# MAGIC
# MAGIC     {
# MAGIC       "alias": "SmartDB-to-cdm.provider.providerDemographic.capitation_row_number",
# MAGIC       "functionName": "dataTransformation",
# MAGIC       "functionParameters": {
# MAGIC         "columnArray": "capitation_row_number",
# MAGIC         "queryExpression": "CASE WHEN CONTRACT_TYPE in ('P','C') THEN ROW_NUMBER() OVER (PARTITION BY PROVIDER_ID ORDER BY PROVIDER_ID,RECTYPE DESC,PROV_CONTRACT_TERM_DATE DESC) END"
# MAGIC       }
# MAGIC     },
# MAGIC
# MAGIC
# MAGIC     {
# MAGIC       "alias": "SmartDB-to-cdm.provider.providerDemographic.providerCapitationContractIndicator",
# MAGIC       "functionName": "dataTransformation",
# MAGIC       "functionParameters": {
# MAGIC         "columnArray": "providerCapitationContractIndicator",
# MAGIC         "queryExpression": "CASE WHEN capitation_row_number = 1 THEN CONTRACT_TYPE else cast (null as string) END"
# MAGIC       }
# MAGIC     },
# MAGIC ]}
# MAGIC """
# MAGIC val Native = com.optum.ivm.components.DataTransformer.DataTransformer.performTransformations(spark, Raw, com.optum.ivm.components.DataTransformer.DataTransformer.parseDataObject(Transformations))
# MAGIC
# MAGIC
# MAGIC display(Native)

# COMMAND ----------

# DBTITLE 1,Date format fix
# MAGIC %scala
# MAGIC import org.apache.spark.sql._
# MAGIC import org.apache.spark.sql.types._
# MAGIC import org.apache.spark.sql.functions._
# MAGIC import net.liftweb.json._
# MAGIC import com.optum.ivm.DataReader._
# MAGIC import com.optum.ivm.components.DataTransformer._
# MAGIC import com.optum.ivm.DataWriter._
# MAGIC
# MAGIC val T = "{\"alias\":\"🧪\",\"functionName\":\"dataTransformation\",\"functionParameters\":{\"columnArray\":\""; 
# MAGIC val E = "\",\"queryExpression\":\""
# MAGIC
# MAGIC val Raw = DataReader.readDataObject(DataReader.parseDataObject(s"""{
# MAGIC     "filePath":"abfss://raw-data@dlsoipdirawtest2.dfs.core.windows.net/uhcmcaid/2025-04-11/provider-monthly/Provider_Extract_PA/2025_04_11_Provider_Contract_Type_Test.csv",
# MAGIC     "fileType":"csv","mappingPath":"","name":"PRV","typeParameters":{
# MAGIC     "header":"true","delimiter":",","dataSourceColumnName":"Data_Source"
# MAGIC }}"""), spark)
# MAGIC
# MAGIC val Transformations = s"""{"dataObjects":[
# MAGIC {"alias":"🐗","functionName":"sqlExpressionOnColumns","functionParameters":{"queryExpression":"CASE WHEN TRIM(`colName`) = '' THEN CAST(NULL AS STRING) ELSE TRIM(`colName`) END as `colName`"}},
# MAGIC
# MAGIC     {
# MAGIC       "alias": "SmartDB-to-cdm.provider.providerDemographic.providerGender",
# MAGIC       "functionName": "dataTransformation",
# MAGIC       "functionParameters": {
# MAGIC         "columnArray": "providerGender",
# MAGIC         "queryExpression": "cast (null as string)"
# MAGIC       }
# MAGIC     },
# MAGIC
# MAGIC     {
# MAGIC         "alias": "SmartDB-to-cdm.provider.providerDemographic.PROV_CONTRACT_EFFECTIVE_DATE_convert",
# MAGIC         "functionName": "dataTransformation",
# MAGIC         "functionParameters": {
# MAGIC           "columnArray": "PROV_CONTRACT_EFFECTIVE_DATE_convert",
# MAGIC           "queryExpression": "date_format(to_date(PROV_CONTRACT_EFFECTIVE_DATE, 'MM/dd/yyyy'), 'yyyyMMdd')"
# MAGIC       }
# MAGIC     },
# MAGIC
# MAGIC     {
# MAGIC       "alias": "SmartDB-to-cdm.provider.providerDemographic.providerDemographicRecordEffectiveDate",
# MAGIC       "functionName": "dataTransformation",
# MAGIC       "functionParameters": {
# MAGIC         "columnArray": "providerDemographicRecordEffectiveDate",
# MAGIC         "queryExpression": "min(date_format(to_date(PROV_CONTRACT_EFFECTIVE_DATE, 'MM/dd/yyyy'), 'yyyyMMdd')) over (partition by PROVIDER_ID,PROV_DIM_ID,PROV_ENTITY,RECTYPE)"
# MAGIC       }
# MAGIC     },
# MAGIC
# MAGIC ]}
# MAGIC """
# MAGIC val Native = com.optum.ivm.components.DataTransformer.DataTransformer.performTransformations(spark, Raw, com.optum.ivm.components.DataTransformer.DataTransformer.parseDataObject(Transformations))
# MAGIC
# MAGIC display(Native)

# COMMAND ----------

date_format((ORIGINAL_EFFECTIVE_DATE),'yyyyMMdd')
regexp_replace(DOB,'\\\\[^0-9]','')
regexp_replace(date_format((ORIGINAL_EFFECTIVE_DATE),'yyyyMMdd'),'\\\\[^0-9]','')


# COMMAND ----------

# MAGIC %scala
# MAGIC import org.apache.spark.sql._;import org.apache.spark.sql.types._;import org.apache.spark.sql.functions._;import net.liftweb.json._;import com.optum.ivm.DataReader._;import com.optum.ivm.components.DataTransformer._;import com.optum.ivm.DataWriter._
# MAGIC
# MAGIC val T = "{\"alias\":\"🧪\",\"functionName\":\"dataTransformation\",\"functionParameters\":{\"columnArray\":\""; 
# MAGIC val E = "\",\"queryExpression\":\""
# MAGIC //val cId="1731445310";val runId="1"
# MAGIC
# MAGIC val Raw = DataReader.readDataObject(DataReader.parseDataObject(s"""{
# MAGIC     "filePath":"abfss://raw-data@dlsoipdirawtest2.dfs.core.windows.net/uhcmcaid/2025-04-09/provider-monthly/Provider_Extract_HI/part-00000-tid-4661255981359903274-286ea0e4-76a0-4a65-b8a6-ea7427f252cd-79078-1-c000.csv",
# MAGIC     "fileType":"csv","mappingPath":"","name":"PRV","typeParameters":{
# MAGIC     "header":"true","delimiter":",","dataSourceColumnName":"Data_Source"
# MAGIC }}"""), spark)
# MAGIC ////.distinct()
# MAGIC
# MAGIC
# MAGIC
# MAGIC val Transformations = s"""{"dataObjects":[
# MAGIC {"alias":"🐗","functionName":"sqlExpressionOnColumns","functionParameters":{"queryExpression":"CASE WHEN TRIM(`colName`) = '' THEN CAST(NULL AS STRING) ELSE TRIM(`colName`) END as `colName`"}},
# MAGIC
# MAGIC
# MAGIC     {
# MAGIC       "alias": "SmartDB-to-cdm.provider.providerCorrespondence.ADDR_TERM_DATE_Temp",
# MAGIC       "functionName": "dataTransformation",
# MAGIC       "functionParameters": {
# MAGIC         "columnArray": "ADDR_TERM_DATE_Temp",
# MAGIC         "queryExpression": "regexp_replace(date_format((ADDR_TERM_DATE),'yyyyMMdd'),'\\\\[^0-9]','')"
# MAGIC       }
# MAGIC     },
# MAGIC     {
# MAGIC       "alias": "SmartDB-to-cdm.provider.providerCorrespondence.providerCorrespondenceRecordExpirationDate_Test",
# MAGIC       "functionName": "dataTransformation",
# MAGIC       "functionParameters": {
# MAGIC         "columnArray": "providerCorrespondenceRecordExpirationDate_Test",
# MAGIC         "queryExpression": "ADDR_TERM_DATE"
# MAGIC       }
# MAGIC     },
# MAGIC     {
# MAGIC       "alias": "SmartDB-to-cdm.provider.providerCorrespondence.providerCorrespondenceRecordExpirationDate_Test2",
# MAGIC       "functionName": "dataTransformation",
# MAGIC       "functionParameters": {
# MAGIC         "columnArray": "providerCorrespondenceRecordExpirationDate_Test2",
# MAGIC         "queryExpression": "ADDR_TERM_DATE_Temp"
# MAGIC       }
# MAGIC     },
# MAGIC     {
# MAGIC       "alias": "SmartDB-to-cdm.provider.providerCorrespondence.providerCorrespondenceRecordExpirationDate",
# MAGIC       "functionName": "dataTransformation",
# MAGIC       "functionParameters": {
# MAGIC         "columnArray": "providerCorrespondenceRecordExpirationDate",
# MAGIC         "queryExpression": "max(ADDR_TERM_DATE_Temp) over (partition by PROVIDER_ID, PROV_DIM_ID, PROV_ENTITY, RECTYPE)"
# MAGIC       }
# MAGIC     },
# MAGIC ]}
# MAGIC """
# MAGIC val Native = com.optum.ivm.components.DataTransformer.DataTransformer.performTransformations(spark, Raw, com.optum.ivm.components.DataTransformer.DataTransformer.parseDataObject(Transformations))
# MAGIC
# MAGIC
# MAGIC val filteredNative= Native.where($"PROVIDER_ID" === "000887587023")
# MAGIC display(filteredNative)
# MAGIC
# MAGIC
# MAGIC
# MAGIC
# MAGIC //val Leaf = com.optum.ivm.components.DataTransformer.DataTransformer.performTransformations(spark, Native, com.optum.ivm.components.DataTransformer.DataTransformer.parseDataObject(dbutils.fs.head("dbfs:/mnt/dvu/Configs/common/Mem_Leaf.json")))
# MAGIC
# MAGIC //val filteredLeaf= Leaf.where($"MEMB_DIM_ID" === "102259439")
# MAGIC //display(filteredLeaf)
# MAGIC
# MAGIC display(Native)

# COMMAND ----------

