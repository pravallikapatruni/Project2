# Databricks notebook source
# MAGIC %fs
# MAGIC ls abfss://uhcmcaid@dlsoipdimaintest2.dfs.core.windows.net/Member_Extract/Member_Data_Extract_VA/1731194231/

# COMMAND ----------

from pyspark.sql.functions import expr
df_new= spark.read.format("text").option("header","True").option("sep",",").csv("abfss://uhcmcaid@dlsoipdimaintest2.dfs.core.windows.net/Member_Extract/Member_Data_Extract_VA/1731445310/")
#df_new.count()
#display(df_new)
display(df_new.where(expr("MEMB_DIM_ID = '102259439'")))
#display(df_new.where(expr("M1_MBR_3001_MEMBER_ID = 'K4031351301'")))
#display(df_new.where(expr("M1_MBR_BILL_STREET_1 is not null")))

# COMMAND ----------

# MAGIC %scala
# MAGIC import org.apache.spark.sql._;import org.apache.spark.sql.types._;import org.apache.spark.sql.functions._;import net.liftweb.json._;import com.optum.ivm.DataReader._;import com.optum.ivm.components.DataTransformer._;import com.optum.ivm.DataWriter._
# MAGIC
# MAGIC val T = "{\"alias\":\"🧪\",\"functionName\":\"dataTransformation\",\"functionParameters\":{\"columnArray\":\""; 
# MAGIC val E = "\",\"queryExpression\":\""
# MAGIC val cId="1731445310";val runId="1"
# MAGIC
# MAGIC val Raw = DataReader.readDataObject(DataReader.parseDataObject(s"""{
# MAGIC     "filePath":"abfss://uhcmcaid@dlsoipdimaintest2.dfs.core.windows.net/Member_Extract/Member_Data_Extract_VA/1731445310/",
# MAGIC     "fileType":"csv","mappingPath":"","name":"MBR","typeParameters":{
# MAGIC     "header":"true","delimiter":",","dataSourceColumnName":"Data_Source"
# MAGIC }}"""), spark)
# MAGIC ////.distinct()
# MAGIC
# MAGIC val Transformations = s"""{"dataObjects":[
# MAGIC {"alias":"🐗","functionName":"sqlExpressionOnColumns","functionParameters":{"queryExpression":"CASE WHEN TRIM(`colName`) = '' THEN CAST(NULL AS STRING) ELSE TRIM(`colName`) END as `colName`"}},
# MAGIC
# MAGIC ${T}domain${E}'MEMBER'"}},
# MAGIC ${T}specAndVersion${E}'v5.0'"}},
# MAGIC ${T}clientMasterId${E}'UHCRQ'"}},
# MAGIC ${T}clientMasterName${E}'United Healthcare RQ Medicaid'"}},
# MAGIC ${T}oiClientId${E}'2223'"}},
# MAGIC ${T}oiClientName${E}'UHCRQPDIMCAID'"}},
# MAGIC ${T}oiCorrelationId${E}SUBSTRING_INDEX(SUBSTRING_INDEX(Data_Source, '/', -3), '/', 1)"}},
# MAGIC ${T}oiRunId${E}'{{{runId}}}'"}},
# MAGIC ${T}oiSourceFileNames${E}SUBSTRING_INDEX(Data_Source, '/', -1)"}},
# MAGIC ${T}membershipRecordDerivedKey${E}replace(concat_ws('_',MEMB_DIM_ID,coalesce(split_part(DIAMOND_ID,'.',1),' ')),'_ ','')"}},
# MAGIC ${T}membershipRecordGuid${E}FIRST_VALUE(uuid()) OVER (PARTITION BY MEMB_DIM_ID,DIAMOND_ID)"}},
# MAGIC ${T}membershipRecordEffectiveDate${E}regexp_replace(ORIGINAL_EFFECTIVE_DATE,'\\\\[^0-9]','')"}},
# MAGIC ${T}membershipRecordTermDate${E}regexp_replace(MEMBER_LATEST_END_DATE,'\\\\[^0-9]','')"}},
# MAGIC ${T}insurerId${E}'UHCMD'"}},
# MAGIC ${T}insurerName${E}'United Healthcare Medicaid'"}},
# MAGIC ${T}memberId${E}MEMB_DIM_ID"}},
# MAGIC ${T}memberIdSourceSystem${E}'VA'"}},
# MAGIC ${T}RecordEffectiveDate${E}regexp_replace(ORIGINAL_EFFECTIVE_DATE,'\\\\[^0-9]','')"}},
# MAGIC ${T}RecordExpirationDate${E}regexp_replace(MEMBER_LATEST_END_DATE,'\\\\[^0-9]','')"}},
# MAGIC ${T}RecordSequenceNumber${E}dense_rank()over(partition by MEMB_DIM_ID,DIAMOND_ID order by SUBSCRIBER_ID,ORIGINAL_EFFECTIVE_DATE,MEMBER_LATEST_END_DATE,PREV_SUBSCRIBER_ID,DOB,DOD,GENDER,MEMB_FIRST_NAME,MEMB_LAST_NAME,MEMB_MIDDLE_INITIAL,MEMB_STATE,MEMB_ZIP,MEDICAID_NO,RES_PARTY_FIRST_NAME,RES_PARTY_LAST_NAME,RES_PARTY_LAST_TERM_DATE,LANGUAGE_CODE,SUBSCRIBER_INDICATOR,HOME_PHONE_NUMBER,MEMB_ADDRESS_LINE_1,MEMB_ADDRESS_LINE_2,MEMB_CITY,MEMB_STATE,BUS_PHONE_NUMBER)"}},
# MAGIC ${T}membersSubscriberRecordSequenceNumber${E}RecordSequenceNumber"}},
# MAGIC ${T}membersSubscriberRecordEffectiveDate${E}RecordEffectiveDate"}},
# MAGIC ${T}membersSubscriberRecordExpirationDate${E}RecordExpirationDate"}},
# MAGIC ${T}memberSubscriberId${E}SUBSCRIBER_ID"}},
# MAGIC ${T}memberRelationshipToSubscriberCode${E}'18'"}},
# MAGIC ${T}memberRelationshipToSubscriberCodeClientNativeValue${E}SUBSCRIBER_INDICATOR"}},
# MAGIC ${T}memberAltIdsRecordSequenceNumber${E}RecordSequenceNumber"}},
# MAGIC ${T}memberAltIdsRecordEffectiveDate${E}RecordEffectiveDate"}},
# MAGIC ${T}memberAltIdsRecordExpirationDate${E}RecordExpirationDate"}},
# MAGIC ${T}memberClientMasterId${E}split_part(DIAMOND_ID,'.',1)"}},
# MAGIC ${T}memberMcaidId${E}MEDICAID_NO"}},
# MAGIC ${T}memberUcardId${E}SUBSCRIBER_ID"}},
# MAGIC ${T}memberAltIdsClientFieldsSequenceNumber${E}case when PREV_SUBSCRIBER_ID  is not null then 1 else cast(null as Integer) end"}},
# MAGIC ${T}memberAltIdsClientFieldsLabel${E}case when PREV_SUBSCRIBER_ID  is not null then 'CUSTOM_memberPrevSubscriberID' else cast(null as String) end"}},
# MAGIC ${T}memberAltIdsClientFieldsValue${E}case when PREV_SUBSCRIBER_ID  is not null then PREV_SUBSCRIBER_ID  else cast(null as String) end"}},
# MAGIC ${T}memberAltIdsClientFieldsValueDescription${E}cast(null as String) end"}},
# MAGIC ${T}memberNameRecordSequenceNumber${E}RecordSequenceNumber"}},
# MAGIC ${T}memberNameRecordEffectiveDate${E}RecordEffectiveDate"}},
# MAGIC ${T}memberNameRecordExpirationDate${E}RecordExpirationDate"}},
# MAGIC ${T}memberFirstName${E}MEMB_FIRST_NAME"}},
# MAGIC ${T}memberMiddleName${E}MEMB_MIDDLE_INITIAL"}},
# MAGIC ${T}memberLastName${E}MEMB_LAST_NAME"}},
# MAGIC ${T}memberGender${E}GENDER"}},
# MAGIC ${T}memberDateOfBirth${E}regexp_replace(DOB,'\\\\[^0-9]','')"}},
# MAGIC ${T}memberDateOfDeath${E}regexp_replace(DOD,'\\\\[^0-9]','')"}},
# MAGIC ${T}memberSupplementalRecordSequenceNumber${E}RecordSequenceNumber"}},
# MAGIC ${T}memberSupplementalRecordEffectiveDate${E}RecordEffectiveDate"}},
# MAGIC ${T}memberSupplementalRecordExpirationDate${E}RecordExpirationDate"}},
# MAGIC ${T}memberLanguage${E}LANGUAGE_CODE"}},
# MAGIC ${T}memberSupplementalClientFieldsSequenceNumber${E}case when RES_PARTY_FIRST_NAME is not null then 1 else cast(null as Integer) end"}},
# MAGIC ${T}memberSupplementalClientFieldsLabel${E}case when RES_PARTY_FIRST_NAME is not null then 'CUSTOM_memberResPartyFirstName' else cast(null as String) end"}},
# MAGIC ${T}memberSupplementalClientFieldsValue${E}case when RES_PARTY_FIRST_NAME is not null then RES_PARTY_FIRST_NAME else cast(null as String) end"}},
# MAGIC ${T}memberSupplementalClientFieldsValueDescription${E}cast(null as String)"}},
# MAGIC ${T}memberSupplementalClientFieldsSequenceNumber02${E}case when RES_PARTY_LAST_NAME is not null then '2' else cast(null as Integer) end"}},
# MAGIC ${T}memberSupplementalClientFieldsLabel02${E}case when RES_PARTY_LAST_NAME is not null then 'CUSTOM_memberResPartyLastName' else cast(null as String) end"}},
# MAGIC ${T}memberSupplementalClientFieldsValue02${E}case when RES_PARTY_LAST_NAME is not null then RES_PARTY_LAST_NAME else cast(null as String) end"}},
# MAGIC ${T}memberSupplementalClientFieldsValueDescription02${E}cast(null as String)"}},
# MAGIC
# MAGIC ${T}memberSupplementalClientFieldsSequenceNumber03${E}case when RES_PARTY_LAST_TERM_DATE is not null then 3 else cast(null as Integer) end"}},
# MAGIC ${T}memberSupplementalClientFieldsLabel03${E}case when RES_PARTY_LAST_TERM_DATE is not null then 'CUSTOM_memberResPartyLastTermDate' else cast(null as String) end"}},
# MAGIC ${T}memberSupplementalClientFieldsValue03${E}case when RES_PARTY_LAST_TERM_DATE is not null then RES_PARTY_LAST_TERM_DATE else cast(null as String) end"}},
# MAGIC ${T}memberSupplementalClientFieldsValueDescription03${E}cast(null as String)"}},
# MAGIC
# MAGIC ${T}memberAddressType${E}case when (MEMB_ADDRESS_LINE_1 is not null or MEMB_ADDRESS_LINE_2 is not null or MEMB_CITY is not null or MEMB_STATE is not null or MEMB_ZIP is not null or HOME_PHONE_NUMBER is not null) then 'P' else cast(null as String) end"}},
# MAGIC ${T}memberAddressRecordSequenceNumber${E}case when memberAddressType = 'P' then 1 else cast(null as integer) end"}},
# MAGIC ${T}memberAddressRecordEffectiveDate${E}case when memberAddressType = 'P' then RecordEffectiveDate else cast(null as string) end"}},
# MAGIC ${T}memberAddressRecordExpirationDate${E}case when memberAddressType = 'P' then RecordExpirationDate else cast(null as string) end"}},
# MAGIC ${T}memberEmail${E}cast(null as string)"}},
# MAGIC ${T}memberDoNotEmailIndicator${E}cast(null as string)"}},
# MAGIC ${T}memberPhoneNumber${E}case when memberAddressType='P' then HOME_PHONE_NUMBER else cast(null as String) end"}},
# MAGIC ${T}memberDoNotCallIndicator${E}cast(null as string)"}},
# MAGIC ${T}memberAddressTypeClientDefinedValue${E}cast(null as string)"}},
# MAGIC ${T}memberDoNotMailIndicator${E}cast(null as string)"}},
# MAGIC ${T}memberStreetAddress1${E}case when memberAddressType='P' then MEMB_ADDRESS_LINE_1  else cast(null as String) end"}},
# MAGIC ${T}memberStreetAddress2${E}case when memberAddressType='P' then MEMB_ADDRESS_LINE_2 else cast(null as String) end"}},
# MAGIC ${T}memberCity${E}case when memberAddressType='P' then MEMB_CITY else cast(null as String) end"}},
# MAGIC ${T}memberState${E}case when memberAddressType='P' then MEMB_STATE else cast(null as String) end"}},
# MAGIC ${T}memberZip${E}case when memberAddressType='P' then MEMB_ZIP else cast(null as String) end"}},
# MAGIC ${T}memberCounty${E}cast(null as string)"}},
# MAGIC ${T}memberCountry${E}cast(null as string)"}},
# MAGIC ${T}memberAddressGeospatialLatitude${E}cast(null as string)"}},
# MAGIC ${T}memberAddressGeospatialLongitude${E}cast(null as string)"}},
# MAGIC
# MAGIC ${T}memberAddressType02${E}case when BUS_PHONE_NUMBER is not null then 'M' else cast(null as String) end"}},
# MAGIC ${T}memberAddressRecordSequenceNumber02${E}case when memberAddressType02 = 'M' then 2 else cast(null as integer) end"}},
# MAGIC ${T}memberAddressRecordEffectiveDate02${E}case when memberAddressType02 = 'M' then RecordEffectiveDate else cast(null as string) end"}},
# MAGIC ${T}memberAddressRecordExpirationDate02${E}case when memberAddressType02 = 'M' then RecordExpirationDate else cast(null as string) end"}},
# MAGIC ${T}memberEmail02${E}cast(null as string)"}},
# MAGIC ${T}memberDoNotEmailIndicator02${E}cast(null as string)"}},
# MAGIC ${T}memberDoNotEmailIndicator02${E}cast(null as string)"}},
# MAGIC ${T}memberPhoneNumber02${E}case when memberAddressType02 ='M' then BUS_PHONE_NUMBER else cast(null as String) end"}},
# MAGIC ${T}memberDoNotCallIndicator02${E}cast(null as string)"}},
# MAGIC ${T}memberAddressTypeClientDefinedValue02${E}cast(null as string)"}},
# MAGIC ${T}memberDoNotMailIndicator02${E}cast(null as string)"}},
# MAGIC ${T}memberStreetAddress102${E}cast(null as String)"}},
# MAGIC ${T}memberStreetAddress202${E}cast(null as String)"}},
# MAGIC ${T}memberCity02${E}cast(null as String)"}},
# MAGIC ${T}memberState02${E}cast(null as String)"}},
# MAGIC ${T}memberZip02${E}cast(null as String)"}},
# MAGIC ${T}memberCounty02${E}cast(null as string)"}},
# MAGIC ${T}memberCountry02${E}cast(null as string)"}},
# MAGIC ${T}memberAddressGeospatialLatitude02${E}cast(null as string)"}},
# MAGIC ${T}memberAddressGeospatialLongitude02${E}cast(null as string)"}},
# MAGIC
# MAGIC ${T}memberHealthplanEnrollmentRecordSequenceNumber${E}row_number()over(partition by MEMB_DIM_ID,DIAMOND_ID order by LINE_OF_BUSINESS,EFFECTIVE_DATE,TERM_DATE,PROGRAM_TYPE_CODE,PROGRAM_DESC,PLAN_CODE,PLAN_DESC,CLASS_ID,CLASS_DESC,PRODUCT_DESC,PROV_DIM_ID,PROVIDER_ID,PREV_PROVIDER_ID,PROV_GROUP_DIM_ID)"}},
# MAGIC ${T}memberHealthplanEnrollmentRecordGuid${E}uuid()"}},
# MAGIC ${T}memberHealthplanEnrollmentRecordEffectiveDate${E}RecordEffectiveDate"}},
# MAGIC ${T}memberHealthplanEnrollmentRecordExpirationDate${E}RecordExpirationDate"}},
# MAGIC ${T}healthplanContractId${E}PLAN_CODE"}},
# MAGIC ${T}healthplanSubplanId${E}LINE_OF_BUSINESS"}},
# MAGIC ${T}healthplanLob${E}'MCD'"}},
# MAGIC ${T}healthplanMedicaidAidCategory${E}PROGRAM_TYPE_CODE"}},
# MAGIC ${T}healthplanMedicaidAidCategoryClientNativeValue${E}PROGRAM_TYPE_CODE"}},
# MAGIC ${T}healthplanEffectiveDate${E}regexp_replace(EFFECTIVE_DATE,'\\\\[^0-9]','')"}},
# MAGIC ${T}healthplanTerminationDate${E}regexp_replace(TERM_DATE,'\\\\[^0-9]','')"}},
# MAGIC
# MAGIC ${T}healthplanEnrollmentClientFieldsSequenceNumber${E}case when CLASS_ID is not null then 1 else cast(null as Integer) end"}},
# MAGIC ${T}healthplanEnrollmentClientFieldsLabel${E}case when CLASS_ID is not null then 'CUSTOM_healthplanClassID' else cast(null as String) end"}},
# MAGIC ${T}healthplanEnrollmentClientFieldsValue${E}case when CLASS_ID is not null then CLASS_ID else cast(null as String) end"}},
# MAGIC ${T}healthplanEnrollmentClientFieldsValueDescription${E}cast(null as String)"}},
# MAGIC ${T}healthplanEnrollmentClientFieldsSequenceNumber02${E}case when PROGRAM_DESC is not null then 2 else cast(null as Integer) end"}},
# MAGIC ${T}healthplanEnrollmentClientFieldsLabel02${E}case when PROGRAM_DESC is not null then 'CUSTOM_healthplanProgramDesc' else cast(null as String) end"}},
# MAGIC ${T}healthplanEnrollmentClientFieldsValue02${E}case when PROGRAM_DESC is not null then PROGRAM_DESC else cast(null as String) end"}},
# MAGIC ${T}healthplanEnrollmentClientFieldsValueDescription02${E}cast(null as String)"}},
# MAGIC ${T}healthplanEnrollmentClientFieldsSequenceNumber03${E}case when PRODUCT_DESC is not null then 3 else cast(null as Integer) end"}},
# MAGIC ${T}healthplanEnrollmentClientFieldsLabel03${E}case when PRODUCT_DESC is not null then 'CUSTOM_healthplanProductDesc' else cast(null as String) end"}},
# MAGIC ${T}healthplanEnrollmentClientFieldsValue03${E}case when PRODUCT_DESC is not null then PRODUCT_DESC else cast(null as String) end"}},
# MAGIC ${T}healthplanEnrollmentClientFieldsValueDescription03${E}cast(null as String)"}},
# MAGIC ${T}healthplanEnrollmentClientFieldsSequenceNumber04${E}case when PLAN_DESC is not null then  4  else cast(null as Integer) end"}},
# MAGIC ${T}healthplanEnrollmentClientFieldsLabel04${E}case when PLAN_DESC is not null then 'CUSTOM_healthplanPlanDesc' else cast(null as String) end"}},
# MAGIC ${T}healthplanEnrollmentClientFieldsValue04${E}case when PLAN_DESC is not null then PLAN_DESC else cast(null as String) end"}},
# MAGIC ${T}healthplanEnrollmentClientFieldsValueDescription04${E}cast(null as String)"}},
# MAGIC ${T}healthplanEnrollmentClientFieldsSequenceNumber05${E}case when CLASS_DESC is not null then 5 else cast(null as Integer) end"}},
# MAGIC ${T}healthplanEnrollmentClientFieldsLabel05${E}case when CLASS_DESC is not null then 'CUSTOM_healthplanClassDesc' else cast(null as String) end"}},
# MAGIC ${T}healthplanEnrollmentClientFieldsValue05${E}case when CLASS_DESC is not null then CLASS_DESC else cast(null as String) end"}},
# MAGIC ${T}healthplanEnrollmentClientFieldsValueDescription05${E}cast(null as String)"}},
# MAGIC
# MAGIC ${T}memberPcpRecordSequenceNumber${E}row_number()over(partition by MEMB_DIM_ID,DIAMOND_ID order by LINE_OF_BUSINESS,EFFECTIVE_DATE,TERM_DATE,PROGRAM_TYPE_CODE,PROGRAM_DESC,PLAN_CODE,PLAN_DESC,CLASS_ID,CLASS_DESC,PRODUCT_DESC,PROV_DIM_ID,PROVIDER_ID,PREV_PROVIDER_ID,PROV_GROUP_DIM_ID)"}},
# MAGIC ${T}memberPcpRecordEffectiveDate${E}RecordEffectiveDate"}},
# MAGIC ${T}memberPcpRecordExpirationDate${E}RecordExpirationDate"}},
# MAGIC ${T}memberPrimaryCareProviderId${E}PROVIDER_ID"}},
# MAGIC ${T}memberPrimaryCareProviderGroupId${E}split_part(PROV_GROUP_DIM_ID,'.',1)"}},
# MAGIC ${T}memberPrimaryCareProviderAssignmentStartDate${E}regexp_replace(EFFECTIVE_DATE,'\\\\[^0-9]','')"}},
# MAGIC ${T}memberPrimaryCareProviderAssignmentEndDate${E}regexp_replace(TERM_DATE,'\\\\[^0-9]','')"}},
# MAGIC
# MAGIC ${T}memberPrimaryCareProviderClientFieldsSequenceNumber${E}1"}},
# MAGIC ${T}memberPrimaryCareProviderClientFieldsLabel${E}'memberPrimaryCareProviderSourceSystemId'"}},
# MAGIC ${T}memberPrimaryCareProviderClientFieldsValue${E}'VA'"}},
# MAGIC ${T}memberPrimaryCareProviderClientFieldsValueDescription${E}cast(null as String)"}},
# MAGIC
# MAGIC ${T}memberPrimaryCareProviderClientFieldsSequenceNumber02${E}2"}},
# MAGIC ${T}memberPrimaryCareProviderClientFieldsLabel02${E}'memberPrimaryCareProviderGroupSourceSystemId'"}},
# MAGIC ${T}memberPrimaryCareProviderClientFieldsValue02${E}'VA'"}},
# MAGIC ${T}memberPrimaryCareProviderClientFieldsValueDescription02${E}cast(null as String)"}},
# MAGIC
# MAGIC ${T}memberPrimaryCareProviderClientFieldsSequenceNumber03${E}case when PROV_DIM_ID is not null then 3 else cast(null as Integer) end"}},
# MAGIC ${T}memberPrimaryCareProviderClientFieldsLabel03${E}case when PROV_DIM_ID is not null then 'CUSTOM_pcpProvDimId' else cast(null as String) end"}},
# MAGIC ${T}memberPrimaryCareProviderClientFieldsValue03${E}case when PROV_DIM_ID is not null then split_part(PROV_DIM_ID,'.',1) else cast(null as String) end"}},
# MAGIC ${T}memberPrimaryCareProviderClientFieldsValueDescription03${E}cast(null as String)"}},
# MAGIC
# MAGIC
# MAGIC
# MAGIC
# MAGIC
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
# MAGIC val Leaf = com.optum.ivm.components.DataTransformer.DataTransformer.performTransformations(spark, Native, com.optum.ivm.components.DataTransformer.DataTransformer.parseDataObject(dbutils.fs.head("dbfs:/mnt/dvu/Configs/common/Mem_Leaf.json")))
# MAGIC
# MAGIC val filteredLeaf= Leaf.where($"MEMB_DIM_ID" === "102259439")
# MAGIC display(filteredLeaf)
# MAGIC
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %scala
# MAGIC Leaf.where(expr("memberId ='95386587'")).createOrReplaceGlobalTempView(s"${cId}_member")
# MAGIC
# MAGIC dbutils.notebook.run("/Workspace/Shared/jsonify-member 5.0", 0, Map(
# MAGIC   "pipelineConfiguration" -> "/dbfs/mnt/dvu/Configs/sample/member/Config_Mem_Samplepdi.json", 
# MAGIC   "nodeName" -> "Json_Mem",
# MAGIC   "pipelineName" -> "samplepdi-mem",  
# MAGIC   "localPipelineName" -> "json-mem", 
# MAGIC   "correlationId" -> s"$cId"))
# MAGIC
# MAGIC display(spark.sql(s"select * from global_temp.${cId}_member").distinct)
# MAGIC //spark.sql(s"select * from global_temp.${cId}_prov").distinct.write.mode(SaveMode.Overwrite).json(s"dbfs:/mnt/dvu/Data/sample/provider/${cId}/${rId}/samplepdi_prov.json")