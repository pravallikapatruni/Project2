// Databricks notebook source
// DBTITLE 1,Leaf
import org.apache.spark.sql._;import org.apache.spark.sql.types._;import org.apache.spark.sql.functions._;import net.liftweb.json._;import com.optum.ivm.DataReader._;import com.optum.ivm.components.DataTransformer._;import com.optum.ivm.DataWriter._

val T = "{\"alias\":\"🧪\",\"functionName\":\"dataTransformation\",\"functionParameters\":{\"columnArray\":\""; val E = "\",\"queryExpression\":\""
val cId="00000000";val rId="240625"
val Raw = DataReader.readDataObject(DataReader.parseDataObject(s"""{
    "filePath":"dbfs:/mnt/dvu/Data/sample/member/sample_member_v5_az.txt",
    "fileType":"csv","mappingPath":"","name":"testfile","typeParameters":{
    "header":"true","sep":",","dataSourceColumnName":"Data_Source"
}}"""), spark).distinct()

val NativeTransformations = s"""{"dataObjects":[

{"alias":"🐗","functionName":"sqlExpressionOnColumns","functionParameters":{"queryExpression":"CASE WHEN TRIM(`colName`) = '' OR TRIM(`colName`) = 'null' THEN CAST(NULL AS STRING) ELSE `colName` END as `colName`"}},

{"alias":"🧵MANIFEST🧵","functionName":"dataTransformation","functionParameters":{"columnArray":"domain","queryExpression":"'Member'"}},
{"alias":"🧵","functionName":"dataTransformation","functionParameters":{"columnArray":"specAndVersion","queryExpression":"'v5.0'"}},

{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"oiCorrelationId","queryExpression":"'{{{correlationId}}}'"}},
{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"oiRunId","queryExpression":"'{{{runId}}}'"}},
{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"oiSourceFileNames","queryExpression":"SUBSTRING_INDEX(Data_Source, '/', -3)"}},

{"alias":"🧪MEMBER DERIVED🧪","functionName":"dataTransformation","functionParameters":{"columnArray":"membershipRecordDerivedKey","queryExpression":"CONCAT(COALESCE(insurerId,''),COALESCE(memberId,''),COALESCE(memberDependentCode,''),COALESCE(memberIdSourceSystem,''))"}},


{"alias":"❎MEMBERSHIP RECORD GUID❎","functionName":"dataTransformation","functionParameters":{"columnArray":"membershipRecordGuid","queryExpression":"FIRST_VALUE(uuid()) OVER (PARTITION BY membershipRecordDerivedKey)"}},


{"alias":"#️⃣MEMBER SUBSCRIBER#️⃣","functionName":"dataTransformation","functionParameters":{"columnArray":"membersSubscriberRecordSequenceNumber","queryExpression":"1"}},
{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"membersSubscriberRecordEffectiveDate","queryExpression":"membershipRecordEffectiveDate"}},
{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"membersSubscriberRecordExpirationDate","queryExpression":"membershipRecordTermDate"}},

{"alias":"#️⃣MEMBER #️⃣","functionName":"dataTransformation","functionParameters":{"columnArray":"memberAltIdsRecordSequenceNumber","queryExpression":"1"}},
{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"memberAltIdsRecordEffectiveDate","queryExpression":"membershipRecordEffectiveDate"}},
{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"memberAltIdsRecordExpirationDate","queryExpression":"membershipRecordTermDate"}},

{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"memberHicn,memberMbi,memberMcaidId,memberCcardId,memberDcardId,memberRcardId,memberUcardId,memberDeidentifiedId,memberCmcal,memberQarrCin","queryExpression":"''"}},

{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"memberNameRecordSequenceNumber","queryExpression":"1"}},
{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"memberNameRecordEffectiveDate","queryExpression":"membershipRecordEffectiveDate"}},
{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"memberNameRecordExpirationDate","queryExpression":"membershipRecordTermDate"}},

{"alias":"#️⃣MEMBER SUPPLEMENTAL#️⃣","functionName":"dataTransformation","functionParameters":{"columnArray":"memberSupplementalRecordSequenceNumber","queryExpression":"1"}},
{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"memberSupplementalRecordEffectiveDate","queryExpression":"membershipRecordEffectiveDate"}},
{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"memberSupplementalRecordExpirationDate","queryExpression":"membershipRecordTermDate"}},

{"alias":"#️⃣memberAltIdsClientFields<--membershipRecordClientCustomField 1-2 in Template#️⃣","functionName":"dataTransformation","functionParameters":{"columnArray":"memberAltIdsClientFieldsSequenceNumber","queryExpression":"1"}},
{"alias":"🧵","functionName":"dataTransformation","functionParameters":{"columnArray":"memberAltIdsClientFieldsLabel","queryExpression":"'CUSTOM_Member_SecondaryID'"}},
{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"memberAltIdsClientFieldsValue","queryExpression":"Member_SecondaryID"}},
{"alias":"🧵","functionName":"dataTransformation","functionParameters":{"columnArray":"memberAltIdsClientFieldsValueDescription","queryExpression":"''"}},

{"alias":"#healthplanEnrollmentClientFields<--memberHealthplanEnrollmentRecordClientCustomField 1-4 in Template#️⃣","functionName":"dataTransformation","functionParameters":{"columnArray":"healthplanEnrollmentClientFieldsSequenceNumber","queryExpression":"1"}},
{"alias":"🧵","functionName":"dataTransformation","functionParameters":{"columnArray":"healthplanEnrollmentClientFieldsLabel","queryExpression":"'CUSTOM_Coverage_Class'"}},
{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"healthplanEnrollmentClientFieldsValue","queryExpression":"Coverage_Class"}},
{"alias":"🧵","functionName":"dataTransformation","functionParameters":{"columnArray":"healthplanEnrollmentClientFieldsValueDescription","queryExpression":"''"}},
{"alias":"#healthplanEnrollmentClientFields<--memberHealthplanEnrollmentRecordClientCustomField 1-4 in Template#️⃣","functionName":"dataTransformation","functionParameters":{"columnArray":"healthplanEnrollmentClientFieldsSequenceNumber2","queryExpression":"2"}},
{"alias":"🧵","functionName":"dataTransformation","functionParameters":{"columnArray":"healthplanEnrollmentClientFieldsLabel2","queryExpression":"'CUSTOM_Market_Packaging_Number'"}},
{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"healthplanEnrollmentClientFieldsValue2","queryExpression":"Market_Packaging_Number"}},
{"alias":"🧵","functionName":"dataTransformation","functionParameters":{"columnArray":"healthplanEnrollmentClientFieldsValueDescription2","queryExpression":"''"}},
{"alias":"#healthplanEnrollmentClientFields<--memberHealthplanEnrollmentRecordClientCustomField 1-4 in Template#️⃣","functionName":"dataTransformation","functionParameters":{"columnArray":"healthplanEnrollmentClientFieldsSequenceNumber3","queryExpression":"3"}},
{"alias":"🧵","functionName":"dataTransformation","functionParameters":{"columnArray":"healthplanEnrollmentClientFieldsLabel3","queryExpression":"'CUSTOM_Legal_Entity_Nbr'"}},
{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"healthplanEnrollmentClientFieldsValue3","queryExpression":"Legal_Entity_Nbr"}},
{"alias":"🧵","functionName":"dataTransformation","functionParameters":{"columnArray":"healthplanEnrollmentClientFieldsValueDescription3","queryExpression":"''"}},
{"alias":"#healthplanEnrollmentClientFields<--memberHealthplanEnrollmentRecordClientCustomField 1-4 in Template#️⃣","functionName":"dataTransformation","functionParameters":{"columnArray":"healthplanEnrollmentClientFieldsSequenceNumber4","queryExpression":"4"}},
{"alias":"🧵","functionName":"dataTransformation","functionParameters":{"columnArray":"healthplanEnrollmentClientFieldsLabel4","queryExpression":"'CUSTOM_providerLocationTin'"}},
{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"healthplanEnrollmentClientFieldsValue4","queryExpression":"providerLocationTin"}},
{"alias":"🧵","functionName":"dataTransformation","functionParameters":{"columnArray":"healthplanEnrollmentClientFieldsValueDescription4","queryExpression":"''"}},


{"alias":"1","functionName":"dataTransformation","functionParameters":{"columnArray":"memberSupplementalClientFieldsSequenceNumber","queryExpression":"1"}},
{"alias":"🧵","functionName":"dataTransformation","functionParameters":{"columnArray":"memberSupplementalClientFieldsLabel","queryExpression":"'CUSTOM_Deceased_Indicator'"}},
{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"memberSupplementalClientFieldsValue","queryExpression":"Deceased_Indicator"}},
{"alias":"🧵","functionName":"dataTransformation","functionParameters":{"columnArray":"memberSupplementalClientFieldsValueDescription","queryExpression":"''"}},




{"alias":"#️⃣MEMBER ADDRESS 01#️⃣","functionName":"dataTransformation","functionParameters":{"columnArray":"memberAddressRecordSequenceNumber","queryExpression":"1"}},
{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"memberAddressRecordEffectiveDate","queryExpression":"membershipRecordEffectiveDate"}},
{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"memberAddressRecordExpirationDate","queryExpression":"membershipRecordTermDate"}},
{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"memberEmail","queryExpression":"memberMailingAddressEmail"}},
{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"memberDoNotEmailIndicator","queryExpression":"memberMailingAddressDoNotEmailIndicator"}},
{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"memberPhoneNumber","queryExpression":"memberMailingAddressPhoneNumber"}},
{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"memberDoNotCallIndicator","queryExpression":"memberMailingAddressDoNotCallIndicator"}},
{"alias":"🧵","functionName":"dataTransformation","functionParameters":{"columnArray":"memberAddressType","queryExpression":"'M'"}},
{"alias":"❎","functionName":"dataTransformation","functionParameters":{"columnArray":"memberAddressTypeClientDefinedValue","queryExpression":"''"}},
{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"memberDoNotMailIndicator","queryExpression":"memberMailingAddressDoNotMailIndicator"}},
{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"memberStreetAddress1","queryExpression":"memberMailingStreetAddress1"}},
{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"memberStreetAddress2","queryExpression":"memberMailingStreetAddress2"}},
{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"memberCity","queryExpression":"memberMailingCity"}},
{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"memberState","queryExpression":"memberMailingState"}},
{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"memberZip","queryExpression":"memberMailingZip"}},
{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"memberCounty","queryExpression":"memberMailingCounty"}},
{"alias":"❎","functionName":"dataTransformation","functionParameters":{"columnArray":"memberCountry","queryExpression":"memberMailingCountry"}},
{"alias":"❎","functionName":"dataTransformation","functionParameters":{"columnArray":"memberAddressGeospatialLatitude","queryExpression":"memberMailingAddressGeospatialLatitude"}},
{"alias":"❎","functionName":"dataTransformation","functionParameters":{"columnArray":"memberAddressGeospatialLongitude","queryExpression":"memberMailingAddressGeospatialLongitude"}},

{"alias":"#️⃣MEMBER ADDRESS 02#️⃣","functionName":"dataTransformation","functionParameters":{"columnArray":"memberAddressRecordSequenceNumber02","queryExpression":"2"}},
{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"memberAddressRecordEffectiveDate02","queryExpression":"membershipRecordEffectiveDate"}},
{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"memberAddressRecordExpirationDate02","queryExpression":"membershipRecordTermDate"}},
{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"memberEmail02","queryExpression":"memberPhysicalAddressEmail"}},
{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"memberDoNotEmailIndicator02","queryExpression":"memberPhysicalAddressDoNotEmailIndicator"}},
{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"memberPhoneNumber02","queryExpression":"memberPhysicalAddressPhoneNumber"}},
{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"memberDoNotCallIndicator02","queryExpression":"memberPhysicalAddressDoNotCallIndicator"}},
{"alias":"🧵","functionName":"dataTransformation","functionParameters":{"columnArray":"memberAddressType02","queryExpression":"'P'"}},
{"alias":"❎","functionName":"dataTransformation","functionParameters":{"columnArray":"memberAddressTypeClientDefinedValue02","queryExpression":"''"}},
{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"memberDoNotMailIndicator02","queryExpression":"memberPhysicalAddressDoNotMailIndicator"}},
{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"memberStreetAddress102","queryExpression":"memberPhysicalStreetAddress1"}},
{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"memberStreetAddress202","queryExpression":"memberPhysicalStreetAddress2"}},
{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"memberCity02","queryExpression":"memberPhysicalCity"}},
{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"memberState02","queryExpression":"memberPhysicalState"}},
{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"memberZip02","queryExpression":"memberPhysicalZip"}},
{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"memberCounty02","queryExpression":"memberPhysicalCounty"}},
{"alias":"❎","functionName":"dataTransformation","functionParameters":{"columnArray":"memberCountry02","queryExpression":"memberPhysicalCountry"}},
{"alias":"❎","functionName":"dataTransformation","functionParameters":{"columnArray":"memberAddressGeospatialLatitude02","queryExpression":"memberPhysicalAddressGeospatialLatitude"}},
{"alias":"❎","functionName":"dataTransformation","functionParameters":{"columnArray":"memberAddressGeospatialLongitude02","queryExpression":"memberPhysicalAddressGeospatialLongitude"}},

{"alias":"#️⃣MEMBER ADDRESS 03#️⃣","functionName":"dataTransformation","functionParameters":{"columnArray":"memberAddressRecordSequenceNumber03","queryExpression":"3"}},
{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"memberAddressRecordEffectiveDate03","queryExpression":"membershipRecordEffectiveDate"}},
{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"memberAddressRecordExpirationDate03","queryExpression":"membershipRecordTermDate"}},
{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"memberEmail03","queryExpression":"memberOtherAddressEmail"}},
{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"memberDoNotEmailIndicator03","queryExpression":"memberOtherAddressDoNotEmailIndicator"}},
{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"memberPhoneNumber03","queryExpression":"memberOtherAddressPhoneNumber"}},
{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"memberDoNotCallIndicator03","queryExpression":"memberOtherAddressDoNotCallIndicator"}},
{"alias":"🧵","functionName":"dataTransformation","functionParameters":{"columnArray":"memberAddressType03","queryExpression":"'O'"}},
{"alias":"❎","functionName":"dataTransformation","functionParameters":{"columnArray":"memberAddressTypeClientDefinedValue03","queryExpression":"''"}},
{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"memberDoNotMailIndicator03","queryExpression":"memberOtherAddressDoNotMailIndicator"}},
{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"memberStreetAddress103","queryExpression":"memberOtherStreetAddress1"}},
{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"memberStreetAddress203","queryExpression":"memberOtherStreetAddress2"}},
{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"memberCity03","queryExpression":"memberOtherCity"}},
{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"memberState03","queryExpression":"memberOtherState"}},
{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"memberZip03","queryExpression":"memberOtherZip"}},
{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"memberCounty03","queryExpression":"memberOtherCounty"}},
{"alias":"❎","functionName":"dataTransformation","functionParameters":{"columnArray":"memberCountry03","queryExpression":"memberOtherCountry"}},
{"alias":"❎","functionName":"dataTransformation","functionParameters":{"columnArray":"memberAddressGeospatialLatitude03","queryExpression":"memberOtherAddressGeospatialLatitude"}},
{"alias":"❎","functionName":"dataTransformation","functionParameters":{"columnArray":"memberAddressGeospatialLongitude03","queryExpression":"memberOtherAddressGeospatialLongitude"}}

{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"memberPowerOfAttorneyRecordSequenceNumber","queryExpression":"1"}},
{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"memberPowerOfAttorneyRecordEffectiveDate","queryExpression":"membershipRecordEffectiveDate"}},
{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"memberPowerOfAttorneyRecordExpirationDate","queryExpression":"membershipRecordTermDate"}}

{"alias":"🧵","functionName":"dataTransformation","functionParameters":{"columnArray":"memberHealthplanEnrollmentRecordSequenceNumber","queryExpression":"memberHealthplanEnrollmentRecordSequenceNumber"}},



{"alias":"❎","functionName":"dataTransformation","functionParameters":{"columnArray":"memberHealthplanEnrollmentRecordGuid","queryExpression":"uuid()"}},

{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"memberHealthplanEnrollmentRecordEffectiveDate","queryExpression":"healthplanEffectiveDate"}},
{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"memberHealthplanEnrollmentRecordExpirationDate","queryExpression":"healthplanTerminationDate"}},


{"alias":"❎MEMBERSHIP HEALTHPLAN ENROLLMENT RECORD GUID❎","functionName":"dataTransformation","functionParameters":{"columnArray":"memberHealthplanEnrollmentRecordGuid","queryExpression":"FIRST_VALUE(uuid()) OVER (PARTITION BY (membershipRecordGuid,memberHealthplanEnrollmentRecordEffectiveDate,memberHealthplanEnrollmentRecordExpirationDate,healthplanContractId,healthplanSubplanId))"}},


{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"memberEmployerGroupRecordSequenceNumber","queryExpression":"1"}},

{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"memberPcpRecordSequenceNumber","queryExpression":"1"}},


{"alias":"#️⃣#️⃣","functionName":"dataTransformation","functionParameters":{"columnArray":"memberCobClientFieldsSequenceNumber","queryExpression":"1"}},
{"alias":"🧵","functionName":"dataTransformation","functionParameters":{"columnArray":"memberCobClientFieldsLabel","queryExpression":"'CUSTOM_Customer_Segment_ID'"}},
{"alias":"⏩","functionName":"dataTransformation","functionParameters":{"columnArray":"memberCobClientFieldsValue","queryExpression":"Customer_Segment_ID"}},
{"alias":"🧵","functionName":"dataTransformation","functionParameters":{"columnArray":"memberCobClientFieldsValueDescription","queryExpression":"''"}},


{"alias":"❎MEMBERSHIP COB RECORD GUID❎","functionName":"dataTransformation","functionParameters":{"columnArray":"memberCobRecordGuid","queryExpression":"FIRST_VALUE(uuid()) OVER (PARTITION BY (membershipRecordGuid,memberCobRecordEffectiveDate,memberCobRecordExpirationDate,memberSsn,otherInsurerMemberId,otherInsurerId))"}},


{"alias":"💧","functionName":"columnRenameOrDropOrSelect","functionParameters":{"dropColArray":"clientFileId,clientBatchId,clientFileUsageIndicator,Member_SecondaryID,Deceased_Indicator,membershipRecordClientCustomField3,membershipRecordClientCustomField4,membershipRecordClientCustomField5,membershipRecordClientCustomField6,membershipRecordClientCustomField7,membershipRecordClientCustomField8,membershipRecordClientCustomField9,membershipRecordClientCustomField10,membershipRecordClientCustomField11,membershipRecordClientCustomField12,membershipRecordClientCustomField13,membershipRecordClientCustomField14,membershipRecordClientCustomField15,membershipRecordClientCustomField16,membershipRecordClientCustomField17,membershipRecordClientCustomField18,membershipRecordClientCustomField19,membershipRecordClientCustomField20,Coverage_Class,Market_Packaging_Number,Legal_Entity_Nbr,providerLocationTin,memberHealthplanEnrollmentRecordClientCustomField5,memberHealthplanEnrollmentRecordClientCustomField6,memberHealthplanEnrollmentRecordClientCustomField7,memberHealthplanEnrollmentRecordClientCustomField8,memberHealthplanEnrollmentRecordClientCustomField9,memberHealthplanEnrollmentRecordClientCustomField10,memberHealthplanEnrollmentRecordClientCustomField11,memberHealthplanEnrollmentRecordClientCustomField12,memberHealthplanEnrollmentRecordClientCustomField13,memberHealthplanEnrollmentRecordClientCustomField14,memberHealthplanEnrollmentRecordClientCustomField15,memberHealthplanEnrollmentRecordClientCustomField16,memberHealthplanEnrollmentRecordClientCustomField17,memberHealthplanEnrollmentRecordClientCustomField18,memberHealthplanEnrollmentRecordClientCustomField19,memberHealthplanEnrollmentRecordClientCustomField20,Customer_Segment_ID,memberCobClientCustomField2,memberCobClientCustomField3,memberCobClientCustomField4,memberCobClientCustomField5,memberCobClientCustomField6,memberCobClientCustomField7,memberCobClientCustomField8,memberCobClientCustomField9,memberCobClientCustomField10,memberCobClientCustomField11,memberCobClientCustomField12,memberCobClientCustomField13,memberCobClientCustomField14,memberCobClientCustomField15,memberCobClientCustomField16,memberCobClientCustomField17,memberCobClientCustomField18,memberCobClientCustomField19,memberCobClientCustomField20"}},


{"alias":"🐗","functionName":"sqlExpressionOnColumns","functionParameters":{"queryExpression":"CASE WHEN TRIM(`colName`) = '' OR TRIM(`colName`) = 'null' THEN CAST(NULL AS STRING) ELSE `colName` END as `colName`"}},

]}"""

val Native = com.optum.ivm.components.DataTransformer.DataTransformer.performTransformations(spark, Raw, com.optum.ivm.components.DataTransformer.DataTransformer.parseDataObject(NativeTransformations))
dbutils.fs.put("dbfs:/mnt/dvu/Configs/sample/member/transformations/native/DT_Native.json", NativeTransformations, true)
//Native.write.mode(SaveMode.Overwrite).parquet(s"dbfs:/mnt/dvu/Data/sample/member/${cId}/${rId}/Native.parquet")

val Leaf = com.optum.ivm.components.DataTransformer.DataTransformer.performTransformations(spark, Native, com.optum.ivm.components.DataTransformer.DataTransformer.parseDataObject(dbutils.fs.head("dbfs:/mnt/dvu/Configs/common/Mem_Leaf.json")))

display(Leaf)//.select(Leaf.columns.sorted.map(col):_*))

// COMMAND ----------

// DBTITLE 1,Parquet

val Leaf = spark.read.parquet(s"dbfs:/mnt/dvu/Data/sample/member/${cId}/${rId}/Leaf.parquet")

val MemParquet = com.optum.ivm.components.DataTransformer.DataTransformer.performTransformations(spark, Leaf, com.optum.ivm.components.DataTransformer.DataTransformer.parseDataObject(dbutils.fs.head("dbfs:/mnt/dvu/Configs/common/Mem_Parquet.json")))


val MemCuTs = s"""{"dataObjects":[
${T}domain${E}'MEMBER CUSTOM'"}},
${T}CUSTOM_Coverage_Class${E}healthplanEnrollmentClientFieldsValue"}},
${T}CUSTOM_Market_Packaging_Number${E}healthplanEnrollmentClientFieldsValue2"}},
${T}CUSTOM_Legal_Entity_Nbr${E}healthplanEnrollmentClientFieldsValue3"}},
${T}CUSTOM_providerLocationTin${E}healthplanEnrollmentClientFieldsValue4"}},
${T}CUSTOM_Member_SecondaryID${E}memberAltIdsClientFieldsValue"}},
${T}CUSTOM_Deceased_Indicator${E}memberSupplementalClientFieldsValue"}},
{"alias":"💧","functionName":"columnRenameOrDropOrSelect","functionParameters":{"selectColArray":"domain,specAndVersion,clientMasterId,clientMasterName,oiClientId,oiClientName,oiCorrelationId,oiRunId,oiSourceFileNames,membershipRecordGuid,membershipRecordDerivedKey,insurerId,memberId,memberDependentCode,memberIdSourceSystem,CUSTOM_Member_SecondaryID,CUSTOM_Deceased_Indicator,memberHealthplanEnrollmentRecordSequenceNumber,memberHealthplanEnrollmentRecordGuid,memberHealthplanEnrollmentRecordEffectiveDate,memberHealthplanEnrollmentRecordExpirationDate,healthplanInsurerId,healthplanContractId,healthplanSubplanId,healthplanLob,CUSTOM_Coverage_Class,CUSTOM_Market_Packaging_Number,CUSTOM_Legal_Entity_Nbr,CUSTOM_providerLocationTin"}}
]}"""
val MemParquetCustom = com.optum.ivm.components.DataTransformer.DataTransformer.performTransformations(spark, Leaf, com.optum.ivm.components.DataTransformer.DataTransformer.parseDataObject(MemCuTs))
dbutils.fs.put("dbfs:/mnt/dvu/Configs/sample/member/transformations/parquet-mem/DT_Parquet_Mem_Custom.json", MemCuTs, true)


val MemParquetCob = com.optum.ivm.components.DataTransformer.DataTransformer.performTransformations(spark, Leaf, com.optum.ivm.components.DataTransformer.DataTransformer.parseDataObject(dbutils.fs.head("dbfs:/mnt/dvu/Configs/common/Mem_Parquet_Cob.json")))


val PMCCTransformations = s"""{"dataObjects":[
${T}domain${E}'MEMBER COB CUSTOM'"}},
${T}CUSTOM_Customer_Segment_ID${E}memberCobClientFieldsValue"}},
{"alias":"💧","functionName":"columnRenameOrDropOrSelect","functionParameters":{"selectColArray":"domain,specAndVersion,clientMasterId,clientMasterName,oiClientId,oiClientName,oiCorrelationId,oiRunId,oiSourceFileNames,membershipRecordGuid,membershipRecordDerivedKey,insurerId,memberId,memberDependentCode,memberIdSourceSystem,memberCobRecordSequenceNumber,memberCobRecordGuid,memberCobRecordEffectiveDate,memberCobRecordExpirationDate,memberSsn,otherInsurerMemberId,otherInsurerId,CUSTOM_Customer_Segment_ID"}}
]}"""
val MemParquetCobCustom = com.optum.ivm.components.DataTransformer.DataTransformer.performTransformations(spark, Leaf, com.optum.ivm.components.DataTransformer.DataTransformer.parseDataObject(PMCCTransformations))
dbutils.fs.put("dbfs:/mnt/dvu/Configs/sample/member/transformations/parquet-mem/DT_Parquet_Mem_Cob_Custom.json", PMCCTransformations, true)


//MemParquet.write.mode(SaveMode.Overwrite).parquet(s"dbfs:/mnt/dvu/Data/sample/member/${cId}/${rId}/Member.parquet")
// MemParquetCustom.write.mode(SaveMode.Overwrite).parquet(s"dbfs:/mnt/dvu/Data/sample/member/${cId}/${rId}/Member_Custom.parquet")
// MemParquetCob.write.mode(SaveMode.Overwrite).parquet(s"dbfs:/mnt/dvu/Data/sample/member/${cId}/${rId}/Member_COB.parquet")
// MemParquetCobCustom.write.mode(SaveMode.Overwrite).parquet(s"dbfs:/mnt/dvu/Data/sample/member/${cId}/${rId}/Member_COB_Custom.parquet")

display(MemParquetCustom)

// COMMAND ----------

// MAGIC %md
// MAGIC #JSON

// COMMAND ----------


Leaf.createOrReplaceGlobalTempView(s"${cId}_member")

dbutils.notebook.run("/Workspace/Shared/jsonify-member 5.0-test", 0, Map(
  "pipelineConfiguration" -> "/dbfs/mnt/dvu/Configs/sample/member/Config_Mem_Samplepdi.json", 
  "nodeName" -> "Json_Mem",
  "pipelineName" -> "samplepdi-mem",  
  "localPipelineName" -> "json-mem", 
  "correlationId" -> s"$cId"))

display(spark.sql(s"select * from global_temp.${cId}_member").distinct)



//spark.sql(s"select * from global_temp.${cId}_member").distinct.write.mode(SaveMode.Overwrite).json(s"dbfs:/mnt/dvu/Data/sample/member/${correlationId}/${runId}/samplepdi_member.json")

// COMMAND ----------


spark.sql(s"select * from global_temp.${cId}_member").distinct.write.mode(SaveMode.Overwrite).json(s"dbfs:/mnt/dvu/Data/sample/member/${cId}/${rId}/samplepdi_member.json")

// COMMAND ----------

// MAGIC %md
// MAGIC #Addresses

// COMMAND ----------

val MemberLeaf = spark.read.parquet(s"dbfs:/mnt/dvu/Data/sample/member/00000000/240520/Leaf.parquet")
val MemberParquet = spark.read.parquet(s"dbfs:/mnt/dvu/Data/sample/member/00000000/240520/Member.parquet")
val MemberParquetCustom = spark.read.parquet(s"dbfs:/mnt/dvu/Data/sample/member/00000000/240520/Member_Custom.parquet")
val MemberParquetCob = spark.read.parquet(s"dbfs:/mnt/dvu/Data/sample/member/00000000/240520/Member_Cob.parquet")
val MemberParquetCobCustom = spark.read.parquet(s"dbfs:/mnt/dvu/Data/sample/member/00000000/240520/Member_Cob_Custom.parquet")
val MemberJSON = spark.read.json(s"dbfs:/mnt/dvu/Data/sample/member/00000000/240520/samplepdi_member.json")


display(MemberJSON)

// COMMAND ----------

