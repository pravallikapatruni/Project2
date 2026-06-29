# Databricks notebook source
display(dbutils.fs.ls("abfss://dvu@dlsoipdimaintest2.dfs.core.windows.net/Data/ppatruni_test/Molina_parquet_split_test2/"))
#Data/ppatruni_test/Molina_parquet_split_test/part-00000-tid-3838205825014017471-946bc3aa-ba0a-4524-9ccb-201ad228e939-53065-1-c000.snappy.parquet

# COMMAND ----------

data_location = "abfss://dvu@dlsoipdimaintest2.dfs.core.windows.net/Data/ktran_test/molina/claims/"
avalon_out = "abfss://dvu@dlsoipdimaintest2.dfs.core.windows.net/Data/ktran_test/molina/avalon_out/"

def delete_rename_file():
    for i in dbutils.fs.ls(data_location):
    
        if i.name == '_SUCCESS' or i.name.startswith('_committed_') or i.name.startswith('_started_'):
            dbutils.fs.rm(data_location + i.name)

        elif i.path.endswith(".txt"):
            csv_file = i.path
            dbutils.fs.mv(csv_file, avalon_out + "AVALON_HPCLAIM_DATA_"+ currentCentralTime +".txt")
            dbutils.fs.rm(data_location, recurse = True)

# COMMAND ----------

df = spark.read.parquet("abfss://dvu@dlsoipdimaintest2.dfs.core.windows.net/Data/ppatruni_test/Molina_parquet_split_test4/part-00000-tid-2410213330531782093-e1965c8c-1bf6-43d1-9513-0e4ec2c819a0-19043-1-c000.snappy.parquet")

#df = spark.read.csv("abfss://dvu@dlsoipdimaintest2.dfs.core.windows.net/Data/ppatruni_test/Molina_parquet_split_test2/part-00000-tid-8128755779456732547-55facc17-5293-498a-ba70-356d1ab027b7-13566-1-c000.csv")

df.createOrReplaceTempView("AVALON_HPCLAIM_SPLITS")


# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC FROM AVALON_HPCLAIM_SPLITS
# MAGIC --WHERE _c1 = 'CA21364201434'
# MAGIC   --and _c0 = 'CHD'
# MAGIC --WHERE LEFT(_c1,2)= 22 --= 'CA22046309978'
# MAGIC

# COMMAND ----------

# MAGIC %sql 
# MAGIC
# MAGIC -- CHECK CHD for Duplciates (No Duplicates found in file /* part-00000-tid-3838205825014017471-946bc3aa-ba0a-4524-9ccb-201ad228e939-53065-1-c000.snappy.parquet */)
# MAGIC SELECT 
# MAGIC   _c1 as ClaimNumber
# MAGIC FROM AVALON_HPCLAIM_SPLITS
# MAGIC WHERE _c0 = 'CHD'
# MAGIC GROUP BY _c1
# MAGIC HAVING COUNT(*) > 1

# COMMAND ----------

# MAGIC %sql
# MAGIC -- CHD MISSING CLN EXAMPLES FILE /* part-00000-tid-3838205825014017471-946bc3aa-ba0a-4524-9ccb-201ad228e939-53065-1-c000.snappy.parquet */
# MAGIC
# MAGIC
# MAGIC SELECT 
# MAGIC   CHD._c0 as RecordType
# MAGIC   ,CHD._c1 as CHD_CLAIM_NUMBER
# MAGIC   ,CLN._c1 as CLN_CLAIM_NUMBER
# MAGIC FROM AVALON_HPCLAIM_SPLITS CHD
# MAGIC LEFT JOIN (
# MAGIC             SELECT DISTINCT 
# MAGIC               _c1
# MAGIC             FROM AVALON_HPCLAIM_SPLITS
# MAGIC             WHERE _c0 = 'CLN'
# MAGIC           ) CLN ON CHD._c1 = CLN._c1
# MAGIC WHERE CHD._c0 = 'CHD'
# MAGIC   AND CLN._c1 IS NULL

# COMMAND ----------

# MAGIC %sql
# MAGIC -- CLN MISSING CHD EXAMPLES FILE /* part-00000-tid-3838205825014017471-946bc3aa-ba0a-4524-9ccb-201ad228e939-53065-1-c000.snappy.parquet */
# MAGIC
# MAGIC
# MAGIC SELECT DISTINCT
# MAGIC   CLN._c0 as RecordType
# MAGIC   ,CLN._c1 as CLN_CLAIM_NUMBER
# MAGIC   ,CHD._c1 as CHD_CLAIM_NUMBER
# MAGIC FROM AVALON_HPCLAIM_SPLITS CLN
# MAGIC LEFT JOIN (
# MAGIC             SELECT DISTINCT 
# MAGIC               _c1
# MAGIC             FROM AVALON_HPCLAIM_SPLITS
# MAGIC             WHERE _c0 = 'CHD'
# MAGIC           ) CHD ON CLN._c1 = CHD._c1
# MAGIC WHERE _c0 = 'CLN'
# MAGIC  AND CHD._c1 IS NULL

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- CHECK IF SUM OF NUMBER OF LINES IN CHD MATCHS RECORDS IN CLN SEGMENTS 
# MAGIC
# MAGIC SELECT 
# MAGIC   CHD._c0 as RecordType
# MAGIC   ,CHD._c1 as ClaimNumber
# MAGIC   ,CHD._c4 as CHD_NumberOfLines 
# MAGIC   ,CLN._c4 as CLN_TotalRecords 
# MAGIC   ,(CASE WHEN CHD._c1 = CLN._c1 AND CHD._c4 = CLN._c4 THEN 'MATCHED' ELSE 'MISSING' END) as MATCHED_STATUS
# MAGIC FROM AVALON_HPCLAIM_SPLITS CHD
# MAGIC LEFT JOIN (
# MAGIC             SELECT 
# MAGIC               _c1 
# MAGIC               ,COUNT(*) as _c4 
# MAGIC             FROM AVALON_HPCLAIM_SPLITS
# MAGIC             WHERE _c0 = 'CLN'
# MAGIC             GROUP BY _c1
# MAGIC          ) CLN ON CHD._c1 = CLN._c1
# MAGIC WHERE _c0 = 'CHD'
# MAGIC   AND (CASE WHEN CHD._c1 = CLN._c1 AND CHD._c4 = CLN._c4 THEN 'MATCHED' ELSE 'MISSING' END) = 'MISSING'
# MAGIC LIMIT 5

# COMMAND ----------

spark.sql("""
    WITH ClaimList AS (
        SELECT 
          CHD._c0 as RecordType
          ,CHD._c1 as ClaimNumber
          ,CHD._c4 as CHD_NumberOfLines 
          ,CLN._c4 as CLN_TotalRecords 
          ,(CASE WHEN CHD._c1 = CLN._c1 AND CHD._c4 = CLN._c4 THEN 'MATCHED' ELSE 'MISSING' END) as MATCHED_STATUS
        FROM AVALON_HPCLAIM_SPLITS CHD
        LEFT JOIN (
                    SELECT 
                      _c1 
                      ,COUNT(*) as _c4 
                    FROM AVALON_HPCLAIM_SPLITS
                    WHERE _c0 = 'CLN'
                    GROUP BY _c1
                 ) CLN ON CHD._c1 = CLN._c1
        WHERE _c0 = 'CHD'
          AND (CASE WHEN CHD._c1 = CLN._c1 AND CHD._c4 = CLN._c4 THEN 'MATCHED' ELSE 'MISSING' END) = 'MATCHED'
        --LIMIT 5
    )
    SELECT *
    FROM (
    SELECT *
      ,ROW_NUMBER()OVER(PARTITION BY ClaimNumber ORDER BY ClaimNumber, RecordTypeOrderID,  ClaimLineNumber) as ORDER_ID
    FROM (
           SELECT 
             "FHD" as RecordType
             ,0 as ClaimNumber
             ,1 as RecordTypeOrderID
             ,1 as ClaimLineNumber
             ,CAST(CONCAT("FHD","\t","I","\t",CURRENT_DATE(),"\t",DATE_FORMAT(CURRENT_TIMESTAMP(),"HH:mm:ss"),"\t","0240","\t","PI","\t","","\t","V3.0") AS STRING) as ColumnCombined
           FROM AVALON_HPCLAIM_SPLITS

           UNION

           SELECT 
             _c0 as RecordType
             ,REGEXP_REPLACE(_c1,"[a-zA-Z]","") as ClaimNumber
             --,REGEXP_EXTRACT(_c1,"\\d+",0) as ClaimNumber
             ,2 as RecordTypeOrderID
             ,1 AS ClaimLineNumber
             ,CONCAT(COALESCE(_c0,''),"\t",COALESCE(_c1,''),"\t",COALESCE(_c2,''),"\t",COALESCE(_c3,''),"\t",COALESCE(_c4,''),"\t"
              ,COALESCE(_c5,''),"\t",COALESCE(_c6,''),"\t",COALESCE(_c7,''),"\t",COALESCE(_c8,''),"\t",COALESCE(_c9,''),"\t",COALESCE(_c10,''),"\t"
              ,COALESCE(_c11,''),"\t",COALESCE(_c12,''),"\t",COALESCE(_c13,''),"\t",COALESCE(_c14,''),"\t",COALESCE(_c15,''),"\t",COALESCE(_c16,''),"\t"
              ,COALESCE(LTRIM(RTRIM(SPLIT(_c17,"\t")[0])),''),"\t",COALESCE(LTRIM(RTRIM(SPLIT(_c18,"\t")[0])),''),"\t",COALESCE(_c19,''),"\t"
              ,COALESCE(_c20,''),"\t",COALESCE(_c21,''),"\t",COALESCE(_c22,''),"\t",COALESCE(_c23,''),"\t",COALESCE(_c24,''),"\t",COALESCE(_c25,''),"\t"
              ,COALESCE(_c26,''),"\t",COALESCE(_c27,''),"\t",COALESCE(_c28,''),"\t",COALESCE(_c29,''),"\t",COALESCE(_c30,''),"\t"
              ,COALESCE(_c31,''),"\t",COALESCE(_c32,''),"\t",COALESCE(_c33,''),"\t",COALESCE(_c34,''),"\t",COALESCE(_c35,''),"\t"
              ,COALESCE(_c36,''),"\t",COALESCE(_c37,''),"\t",COALESCE(_c38,''),"\t",COALESCE(_c39,''),"\t",COALESCE(_c40,''),"\t"
              ,COALESCE(_c41,''),"\t",COALESCE(_c42,''),"\t",COALESCE(_c43,''),"\t",COALESCE(_c44,''),"\t",COALESCE(_c45,''),"\t",COALESCE(_c46,''),"\t"
              ,COALESCE(_c47,''),"\t",COALESCE(_c48,''),"\t",COALESCE(_c49,''),"\t",COALESCE(_c50,''),"\t",COALESCE(_c51,''),"\t",COALESCE(_c52,''),"\t"
              ,COALESCE(_c53,''),"\t",COALESCE(_c54,''),"\t",COALESCE(_c55,''),"\t",COALESCE(_c56,''),"\t",COALESCE(_c57,''),"\t",COALESCE(_c58,''),"\t"
              ,COALESCE(_c59,''),"\t",COALESCE(_c60,''),"\t",COALESCE(_c61,''),"\t",COALESCE(_c62,''),"\t",COALESCE(_c63,''),"\t",COALESCE(_c64,''),"\t"
              ,COALESCE(_c65,''),"\t",COALESCE(_c66,''),"\t",COALESCE(_c67,''),"\t",COALESCE(_c68,''),"\t",COALESCE(_c69,''),"\t",COALESCE(_c70,''),"\t"
              ,COALESCE(_c71,''),"\t",COALESCE(_c72,''),"\t",COALESCE(_c73,''),"\t",COALESCE(_c74,''),"\t",COALESCE(_c75,''),"\t",COALESCE(_c76,''),"\t"
              ,COALESCE(_c77,''),"\t",COALESCE(_c78,''),"\t",COALESCE(_c79,''),"\t",COALESCE(_c80,''),"\t",COALESCE(_c81,'')) as ColumnCombined
            FROM AVALON_HPCLAIM_SPLITS
            WHERE _c1 IN (SELECT DISTINCT ClaimNumber FROM ClaimList)
              AND _c0 = 'CHD'

            UNION 

            SELECT 
             _c0 as RecordType
             ,REGEXP_REPLACE(_c1,"[a-zA-Z]","") as ClaimNumber
             --,REGEXP_EXTRACT(_c1,"\\d+",0) as ClaimNumber
             ,3 as RecordTypeOrderID
             ,CAST(_c2 as INT) as ClaimLineNumber
             ,CONCAT(COALESCE(_c0,''),"\t",COALESCE(_c1,''),"\t",COALESCE(_c2,''),"\t",COALESCE(_c3,''),"\t",COALESCE(_c4,''),"\t",COALESCE(_c5,''),"\t"
               ,COALESCE(_c6,''),"\t",COALESCE(_c7,''),"\t",COALESCE(_c8,''),"\t",COALESCE(_c9,''),"\t",COALESCE(_c10,''),"\t",COALESCE(_c11,''),"\t"
               ,COALESCE(_c12,''),"\t",COALESCE(_c13,''),"\t",COALESCE(_c14,''),"\t",COALESCE(_c15,''),"\t",COALESCE(_c16,''),"\t",COALESCE(_c17,''),"\t"
               ,COALESCE(_c18,''),"\t",COALESCE(_c19,''),"\t",COALESCE(_c20,''),"\t",COALESCE(_c21,''),"\t",COALESCE(_c22,''),"\t",COALESCE(_c23,''),"\t"
               ,COALESCE(_c24,''),"\t",COALESCE(_c25,''),"\t",COALESCE(_c26,''),"\t",COALESCE(_c27,''),"\t",COALESCE(_c28,''),"\t",COALESCE(_c29,''),"\t"
               ,COALESCE(_c30,''),"\t",COALESCE(_c31,''),"\t",COALESCE(_c32,''),"\t",COALESCE(_c33,''),"\t",COALESCE(_c34,''),"\t",COALESCE(_c35,''),"\t"
               ,COALESCE(_c36,''),"\t",COALESCE(_c37,''),"\t",COALESCE(_c38,''),"\t",COALESCE(_c39,''),"\t",COALESCE(_c40,''),"\t",COALESCE(_c41,''),"\t"
               ,COALESCE(_c42,''),"\t",COALESCE(_c43,''),"\t",COALESCE(_c44,''),"\t",COALESCE(_c45,''),"\t",COALESCE(_c46,''),"\t",COALESCE(_c47,''),"\t"
               ,COALESCE(_c48,''),"\t",COALESCE(_c49,''),"\t",COALESCE(_c50,''),"\t",COALESCE(_c51,''),"\t",COALESCE(_c52,''),"\t",COALESCE(_c53,''),"\t"
               ,COALESCE(_c54,''),"\t",COALESCE(_c55,''),"\t",COALESCE(_c56,''),"\t",COALESCE(_c57,''),"\t",COALESCE(_c58,''),"\t",COALESCE(_c59,''),"\t"
               ,COALESCE(_c60,''),"\t",COALESCE(_c61,''),"\t",COALESCE(_c62,''),"\t",COALESCE(_c63,''),"\t",COALESCE(_c64,''),"\t",COALESCE(_c65,''),"\t"
               ,COALESCE(_c66,''),"\t",COALESCE(_c67,''),"\t",COALESCE(_c68,''),"\t",COALESCE(_c69,''),"\t",COALESCE(_c70,''),"\t",COALESCE(_c71,''),"\t"
               ,COALESCE(_c72,''),"\t",COALESCE(_c73,''),"\t",COALESCE(_c74,''),"\t",COALESCE(_c75,''),"\t",COALESCE(_c76,''),"\t",COALESCE(_c77,''),"\t"
               ,COALESCE(_c78,'')) as ColumnCombined
            FROM AVALON_HPCLAIM_SPLITS
            WHERE _c1 IN (SELECT DISTINCT ClaimNumber FROM ClaimList) --'WA22158453434'
              AND _c0 = 'CLN'

            UNION 

            SELECT 
              "FTR" as RecordType
              ,ClaimNumber
              ,4 as RecordTypeOrderID
              ,1 as ClaimLineNumber 
              ,CONCAT("FTR","\t",FileRecordCount) as ColumnCombined
             FROM (
                     SELECT 
                       --MAX(REGEXP_EXTRACT(_c1,"\\d+",0)) as ClaimNumber
                       MAX(REGEXP_REPLACE(_c1,"[a-zA-Z]","")) as ClaimNumber
                       ,COUNT(*) as FileRecordCount
                     FROM AVALON_HPCLAIM_SPLITS
                     WHERE _c1 IN (SELECT DISTINCT ClaimNumber FROM ClaimList)
                   )cnt
          ) A
    ) B 
    ORDER BY ClaimNumber, ORDER_ID
  """).createOrReplaceTempView("CLAIM_TRAILER_VIEW_COMBINED")

# COMMAND ----------

spark.sql("""
    SELECT ColumnCombined
    FROM CLAIM_TRAILER_VIEW_COMBINED
""").repartition(1).write.options(header='False', delimiter='/t', lineSep="\r\n").mode("overwrite").text("abfss://dvu@dlsoipdimaintest2.dfs.core.windows.net/Data/ktran_test/molina/claims/")

# COMMAND ----------

from datetime import datetime
import pytz

CentralTz = pytz.timezone("America/Chicago") 
CentralTzTime = datetime.now(CentralTz)
currentCentralTime = CentralTzTime.strftime("%Y%m%d%H%M%S")

print("The current time in New York is:", currentCentralTime)
# Output: The current time in New York is: 05:36:59
# Output: The current time in New York is: 05:36:59

# COMMAND ----------

delete_rename_file()
        

# COMMAND ----------

display(dbutils.fs.ls("abfss://dvu@dlsoipdimaintest2.dfs.core.windows.net/Data/ktran_test/molina/avalon_out/"))

# COMMAND ----------

df_avalon_ingest = spark.read.format("csv").option("delimiter","`").load("abfss://dvu@dlsoipdimaintest2.dfs.core.windows.net/Data/ktran_test/molina/avalon_out/AVALON_HPCLAIM_20230126151856.txt")

df_avalon_ingest.createOrReplaceTempView("AVALON_INGEST")

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC FROM AVALON_INGEST

# COMMAND ----------

spark.sql("""
SELECT 
SPLIT(_c0,"\t")[0] as RecordType
,SPLIT(_c0,"\t")[1] as ClaimNumber
,SPLIT(_c0,"\t")[2] as ClaimSubmissionTypeCode
,SPLIT(_c0,"\t")[3] as ClaimSystemID
,SPLIT(_c0,"\t")[4] as Numberoflines
,SPLIT(_c0,"\t")[5] as ClaimFromDateofService
,SPLIT(_c0,"\t")[6] as ClaimToDateofService
,SPLIT(_c0,"\t")[7] as ClaimReceivedDate
,SPLIT(_c0,"\t")[8] as ClaimResolvedDate
,SPLIT(_c0,"\t")[9] as ClaimPaidDate
,SPLIT(_c0,"\t")[10] as HPPersonID
,SPLIT(_c0,"\t")[11] as HealthPlanGroupId
,SPLIT(_c0,"\t")[12] as HealthPlanGroupName
,SPLIT(_c0,"\t")[13] as IDCardNumber
,SPLIT(_c0,"\t")[14] as IDCardMemberNumber
,SPLIT(_c0,"\t")[15] as PatientControlNumber
,SPLIT(_c0,"\t")[16] as ValidPatientIndicator
,SPLIT(_c0,"\t")[17] as PatientFirstName
,SPLIT(_c0,"\t")[18] as PatientLastName
,SPLIT(_c0,"\t")[19] as PatientDOB
,SPLIT(_c0,"\t")[20] as PatientGender
,SPLIT(_c0,"\t")[21] as PatientPostalCode
,SPLIT(_c0,"\t")[22] as ICDVersionQualifier
,SPLIT(_c0,"\t")[23] as InstitutionalPrimaryDiagnosisCode
,SPLIT(_c0,"\t")[24] as DiagnosisCode1
,SPLIT(_c0,"\t")[25] as DiagnosisCode2
,SPLIT(_c0,"\t")[26] as DiagnosisCode3
,SPLIT(_c0,"\t")[27] as DiagnosisCode4
,SPLIT(_c0,"\t")[28] as DiagnosisCode5
,SPLIT(_c0,"\t")[29] as DiagnosisCode6
,SPLIT(_c0,"\t")[30] as DiagnosisCode7
,SPLIT(_c0,"\t")[31] as DiagnosisCode8
,SPLIT(_c0,"\t")[32] as DiagnosisCode9
,SPLIT(_c0,"\t")[33] as DiagnosisCode10
,SPLIT(_c0,"\t")[34] as DiagnosisCode11
,SPLIT(_c0,"\t")[35] as DiagnosisCode12
,SPLIT(_c0,"\t")[36] as DiagnosisCode13
,SPLIT(_c0,"\t")[37] as DiagnosisCode14
,SPLIT(_c0,"\t")[38] as DiagnosisCode15
,SPLIT(_c0,"\t")[39] as DiagnosisCode16
,SPLIT(_c0,"\t")[40] as DiagnosisCode17
,SPLIT(_c0,"\t")[41] as DiagnosisCode18
,SPLIT(_c0,"\t")[42] as DiagnosisCode19
,SPLIT(_c0,"\t")[43] as DiagnosisCode20
,SPLIT(_c0,"\t")[44] as DiagnosisCode21
,SPLIT(_c0,"\t")[45] as DiagnosisCode22
,SPLIT(_c0,"\t")[46] as DiagnosisCode23
,SPLIT(_c0,"\t")[47] as DiagnosisCode24
,SPLIT(_c0,"\t")[48] as BillingProviderTaxID
,SPLIT(_c0,"\t")[49] as BillingProviderNPI
,SPLIT(_c0,"\t")[50] as PrimaryCarePhysicianTaxID
,SPLIT(_c0,"\t")[51] as PrimaryCarePhysicianNPI
,SPLIT(_c0,"\t")[52] as BillType
,SPLIT(_c0,"\t")[53] as BlueCardIndicator
,SPLIT(_c0,"\t")[54] as PredeterminationIndicator
,SPLIT(_c0,"\t")[55] as AdjustmentIndicator
,SPLIT(_c0,"\t")[56] as PreviousClaimNumber
,SPLIT(_c0,"\t")[57] as PaidDeniedIndicator
,SPLIT(_c0,"\t")[58] as FundingStatusCode
,SPLIT(_c0,"\t")[59] as LineofBusinessCode
,SPLIT(_c0,"\t")[60] as LineofBusinessDescription
,SPLIT(_c0,"\t")[61] as ProductTypeCode
,SPLIT(_c0,"\t")[62] as ProductTypeDescription
,SPLIT(_c0,"\t")[63] as MembershipQualifierCode
,SPLIT(_c0,"\t")[64] as TPAIndicator
,SPLIT(_c0,"\t")[65] as TPAName
,SPLIT(_c0,"\t")[66] as TPAClientName
,SPLIT(_c0,"\t")[67] as HistoryEvaluationIndicator
,SPLIT(_c0,"\t")[68] as ClaimEnteredDate
,SPLIT(_c0,"\t")[69] as ClaimFrequencyTypeCode
,SPLIT(_c0,"\t")[70] as AlternateHealthPlanClaimNumber
,SPLIT(_c0,"\t")[71] as AlternateHealthPlanPreviousClaimNumber
,SPLIT(_c0,"\t")[72] as BlueCardSCCFNumber
,SPLIT(_c0,"\t")[73] as BillingProviderInternalID
,SPLIT(_c0,"\t")[74] as PrimaryCarePhysicianInternalID
,SPLIT(_c0,"\t")[75] as JurisdictionStateCode
,SPLIT(_c0,"\t")[76] as PlanReportingUnit1Name
,SPLIT(_c0,"\t")[77] as PlanReportingUnit2Name
,SPLIT(_c0,"\t")[78] as PlanReportingUnit3Name
,SPLIT(_c0,"\t")[79] as ClaimHeaderUDF1Value
,SPLIT(_c0,"\t")[80] as AttendingProviderNPI
,SPLIT(_c0,"\t")[81] as AttendingProviderInternalID
FROM AVALON_INGEST
WHERE LEFT(_c0,3) = 'CHD'
""").createOrReplaceTempView("AVALON_CHD")

# COMMAND ----------

spark.sql("""
SELECT 
SPLIT(_c0,"\t")[0] as RecordType
,SPLIT(_c0,"\t")[1] as ClaimNumber
,SPLIT(_c0,"\t")[2] as LineNumber
,SPLIT(_c0,"\t")[3] as LineItemControlNumber
,SPLIT(_c0,"\t")[4] as LineFromDateofService
,SPLIT(_c0,"\t")[5] as LineToDateofService
,SPLIT(_c0,"\t")[6] as HIPAAPlaceofService
,SPLIT(_c0,"\t")[7] as AdjudicatedProcedureCode
,SPLIT(_c0,"\t")[8] as AdjudicatedProcedureCodeModifier1
,SPLIT(_c0,"\t")[9] as AdjudicatedProcedureCodeModifier2
,SPLIT(_c0,"\t")[10] as AdjudicatedProcedureCodeModifier3
,SPLIT(_c0,"\t")[11] as AdjudicatedProcedureCodeModifier4
,SPLIT(_c0,"\t")[12] as BilledProcedureCode
,SPLIT(_c0,"\t")[13] as BilledProcedureCodeModifier1
,SPLIT(_c0,"\t")[14] as BilledProcedureCodeModifier2
,SPLIT(_c0,"\t")[15] as BilledProcedureCodeModifier3
,SPLIT(_c0,"\t")[16] as BilledProcedureCodeModifier4
,SPLIT(_c0,"\t")[17] as PaidUnits
,SPLIT(_c0,"\t")[18] as BilledUnits
,SPLIT(_c0,"\t")[19] as RevenueCode
,SPLIT(_c0,"\t")[20] as RenderingProviderTaxID
,SPLIT(_c0,"\t")[21] as RenderingProviderNPI
,SPLIT(_c0,"\t")[22] as ReferringProviderTaxID
,SPLIT(_c0,"\t")[23] as ReferringProviderNPI
,SPLIT(_c0,"\t")[24] as DiagnosisCodePointer1
,SPLIT(_c0,"\t")[25] as DiagnosisCodePointer2
,SPLIT(_c0,"\t")[26] as DiagnosisCodePointer3
,SPLIT(_c0,"\t")[27] as DiagnosisCodePointer4
,SPLIT(_c0,"\t")[28] as InNetworkIndicator
,SPLIT(_c0,"\t")[29] as PaidDeniedIndicator
,SPLIT(_c0,"\t")[30] as LineStatusCode
,SPLIT(_c0,"\t")[31] as LineStatusDescription
,SPLIT(_c0,"\t")[32] as LineChargeAmount
,SPLIT(_c0,"\t")[33] as PaidAmount
,SPLIT(_c0,"\t")[34] as AllowedAmount
,SPLIT(_c0,"\t")[35] as DeductibleAmount
,SPLIT(_c0,"\t")[36] as CopayAmount
,SPLIT(_c0,"\t")[37] as CoinsuranceAmount
,SPLIT(_c0,"\t")[38] as OtherPatientResponsibilityAmount
,SPLIT(_c0,"\t")[39] as LinePatientResponsibilityAmount
,SPLIT(_c0,"\t")[40] as CDHPPaidAmount
,SPLIT(_c0,"\t")[41] as PayerInitiatedAmount
,SPLIT(_c0,"\t")[42] as ProviderResponsibilityAmount
,SPLIT(_c0,"\t")[43] as OtherResponsibilityAmount
,SPLIT(_c0,"\t")[44] as COBBenefitsAmount
,SPLIT(_c0,"\t")[45] as COBIndicator
,SPLIT(_c0,"\t")[46] as PriorAuthorizationNumber
,SPLIT(_c0,"\t")[47] as CapitationIndicator
,SPLIT(_c0,"\t")[48] as CLIANumber
,SPLIT(_c0,"\t")[49] as RemittanceAdviceRemarkCode1
,SPLIT(_c0,"\t")[50] as RemittanceAdviceRemarkCode2
,SPLIT(_c0,"\t")[51] as RemittanceAdviceRemarkCode3
,SPLIT(_c0,"\t")[52] as RemittanceAdviceRemarkCode4
,SPLIT(_c0,"\t")[53] as RemittanceAdviceRemarkCode5
,SPLIT(_c0,"\t")[54] as ClaimAdjustmentGroupCode01
,SPLIT(_c0,"\t")[55] as ClaimAdjustmentReasonCode01
,SPLIT(_c0,"\t")[56] as ClaimAdjustmentGroupCode02
,SPLIT(_c0,"\t")[57] as ClaimAdjustmentReasonCode02
,SPLIT(_c0,"\t")[58] as ClaimAdjustmentGroupCode03
,SPLIT(_c0,"\t")[59] as ClaimAdjustmentReasonCode03
,SPLIT(_c0,"\t")[60] as ClaimAdjustmentGroupCode04
,SPLIT(_c0,"\t")[61] as ClaimAdjustmentReasonCode04
,SPLIT(_c0,"\t")[62] as ClaimAdjustmentGroupCode05
,SPLIT(_c0,"\t")[63] as ClaimAdjustmentReasonCode05
,SPLIT(_c0,"\t")[64] as ClaimAdjustmentGroupCode06
,SPLIT(_c0,"\t")[65] as ClaimAdjustmentReasonCode06
,SPLIT(_c0,"\t")[66] as ClaimAdjustmentGroupCode07
,SPLIT(_c0,"\t")[67] as ClaimAdjustmentReasonCode07
,SPLIT(_c0,"\t")[68] as ClaimAdjustmentGroupCode08
,SPLIT(_c0,"\t")[69] as ClaimAdjustmentReasonCode08
,SPLIT(_c0,"\t")[70] as ClaimAdjustmentGroupCode09
,SPLIT(_c0,"\t")[71] as ClaimAdjustmentReasonCode09
,SPLIT(_c0,"\t")[72] as ClaimAdjustmentGroupCode10
,SPLIT(_c0,"\t")[73] as ClaimAdjustmentReasonCode10
,SPLIT(_c0,"\t")[74] as RenderingProviderAffiliateIndicator
,SPLIT(_c0,"\t")[75] as ZCode
,SPLIT(_c0,"\t")[76] as RenderingProviderInternalID
,SPLIT(_c0,"\t")[77] as ReferringProviderInternalID
,SPLIT(_c0,"\t")[78] as ClaimLineUDF1Value
FROM AVALON_INGEST
WHERE LEFT(_c0,3) = 'CLN'
""").createOrReplaceTempView("AVALON_CLN")

# COMMAND ----------

# MAGIC %md
# MAGIC #Required Coding

# COMMAND ----------

from datetime import datetime
import pytz

test_location = "abfss://dvu@dlsoipdimaintest2.dfs.core.windows.net/Data/ppatruni_test/Molina_parquet_split_test/"
data_location = "abfss://dvu@dlsoipdimaintest2.dfs.core.windows.net/Data/ktran_test/molina/claims/"
avalon_out = "abfss://dvu@dlsoipdimaintest2.dfs.core.windows.net/Data/ktran_test/molina/avalon_out/"

def delete_rename_file():
    for i in dbutils.fs.ls(data_location):
    
        if i.name == '_SUCCESS' or i.name.startswith('_committed_') or i.name.startswith('_started_'):
            dbutils.fs.rm(data_location + i.name)

        elif i.path.endswith(".txt"):
            csv_file = i.path
            dbutils.fs.mv(csv_file, avalon_out + "AVALON_HPCLAIM_"+ currentCentralTime +".txt")
            dbutils.fs.rm(data_location, recurse = True)

for i in [i.path for i in dbutils.fs.ls(test_location) if i.name.endswith("snappy.parquet")]:
    fullfilePath = i
    
    CentralTz = pytz.timezone("America/Chicago") 
    CentralTzTime = datetime.now(CentralTz)
    currentCentralTime = CentralTzTime.strftime("%Y%m%d%H%M%S")
    
    df = spark.read.parquet(fullfilePath)
    df.createOrReplaceTempView("AVALON_HPCLAIM_SPLITS")
    
    spark.sql("""
    WITH ClaimList AS (
        SELECT 
          CHD._c0 as RecordType
          ,CHD._c1 as ClaimNumber
          ,CHD._c4 as CHD_NumberOfLines 
          ,CLN._c4 as CLN_TotalRecords 
          ,(CASE WHEN CHD._c1 = CLN._c1 AND CHD._c4 = CLN._c4 THEN 'MATCHED' ELSE 'MISSING' END) as MATCHED_STATUS
        FROM AVALON_HPCLAIM_SPLITS CHD
        LEFT JOIN (
                    SELECT 
                      _c1 
                      ,COUNT(*) as _c4 
                    FROM AVALON_HPCLAIM_SPLITS
                    WHERE _c0 = 'CLN'
                    GROUP BY _c1
                 ) CLN ON CHD._c1 = CLN._c1
        WHERE _c0 = 'CHD'
          AND (CASE WHEN CHD._c1 = CLN._c1 AND CHD._c4 = CLN._c4 THEN 'MATCHED' ELSE 'MISSING' END) = 'MATCHED'
        LIMIT 5
    )
    SELECT *
    FROM (
              SELECT *
                ,ROW_NUMBER()OVER(PARTITION BY ClaimNumber ORDER BY ClaimNumber, RecordTypeOrderID,  ClaimLineNumber) as ORDER_ID
              FROM (
                     SELECT 
                       "FHD" as RecordType
                       ,0 as ClaimNumber
                       ,1 as RecordTypeOrderID
                       ,1 as ClaimLineNumber
                       ,CAST(CONCAT("FHD","\t","I","\t",CURRENT_DATE(),"\t",DATE_FORMAT(CURRENT_TIMESTAMP(),"HH:mm:ss"),"\t","0240","\t","PI","\t","","\t","V3.0") AS STRING) as ColumnCombined
                     FROM AVALON_HPCLAIM_SPLITS

                     UNION

                     SELECT 
                       _c0 as RecordType
                       ,REGEXP_REPLACE(_c1,"[a-zA-Z]","") as ClaimNumber
                       --,REGEXP_EXTRACT(_c1,"\\d+",0) as ClaimNumber
                       ,2 as RecordTypeOrderID
                       ,1 AS ClaimLineNumber
                       ,CONCAT(COALESCE(_c0,''),"\t",COALESCE(_c1,''),"\t",COALESCE(_c2,''),"\t",COALESCE(_c3,''),"\t",COALESCE(_c4,''),"\t"
                        ,COALESCE(_c5,''),"\t",COALESCE(_c6,''),"\t",COALESCE(_c7,''),"\t",COALESCE(_c8,''),"\t",COALESCE(_c9,''),"\t",COALESCE(_c10,''),"\t"
                        ,COALESCE(_c11,''),"\t",COALESCE(_c12,''),"\t",COALESCE(_c13,''),"\t",COALESCE(_c14,''),"\t",COALESCE(_c15,''),"\t",COALESCE(_c16,''),"\t"
                        ,COALESCE(LTRIM(RTRIM(SPLIT(_c17,"\t")[0])),''),"\t",COALESCE(LTRIM(RTRIM(SPLIT(_c18,"\t")[0])),''),"\t",COALESCE(_c19,''),"\t"
                        ,COALESCE(_c20,''),"\t",COALESCE(_c21,''),"\t",COALESCE(_c22,''),"\t",COALESCE(_c23,''),"\t",COALESCE(_c24,''),"\t",COALESCE(_c25,''),"\t"
                        ,COALESCE(_c26,''),"\t",COALESCE(_c27,''),"\t",COALESCE(_c28,''),"\t",COALESCE(_c29,''),"\t",COALESCE(_c30,''),"\t"
                        ,COALESCE(_c31,''),"\t",COALESCE(_c32,''),"\t",COALESCE(_c33,''),"\t",COALESCE(_c34,''),"\t",COALESCE(_c35,''),"\t"
                        ,COALESCE(_c36,''),"\t",COALESCE(_c37,''),"\t",COALESCE(_c38,''),"\t",COALESCE(_c39,''),"\t",COALESCE(_c40,''),"\t"
                        ,COALESCE(_c41,''),"\t",COALESCE(_c42,''),"\t",COALESCE(_c43,''),"\t",COALESCE(_c44,''),"\t",COALESCE(_c45,''),"\t",COALESCE(_c46,''),"\t"
                        ,COALESCE(_c47,''),"\t",COALESCE(_c48,''),"\t",COALESCE(_c49,''),"\t",COALESCE(_c50,''),"\t",COALESCE(_c51,''),"\t",COALESCE(_c52,''),"\t"
                        ,COALESCE(_c53,''),"\t",COALESCE(_c54,''),"\t",COALESCE(_c55,''),"\t",COALESCE(_c56,''),"\t",COALESCE(_c57,''),"\t",COALESCE(_c58,''),"\t"
                        ,COALESCE(_c59,''),"\t",COALESCE(_c60,''),"\t",COALESCE(_c61,''),"\t",COALESCE(_c62,''),"\t",COALESCE(_c63,''),"\t",COALESCE(_c64,''),"\t"
                        ,COALESCE(_c65,''),"\t",COALESCE(_c66,''),"\t",COALESCE(_c67,''),"\t",COALESCE(_c68,''),"\t",COALESCE(_c69,''),"\t",COALESCE(_c70,''),"\t"
                        ,COALESCE(_c71,''),"\t",COALESCE(_c72,''),"\t",COALESCE(_c73,''),"\t",COALESCE(_c74,''),"\t",COALESCE(_c75,''),"\t",COALESCE(_c76,''),"\t"
                        ,COALESCE(_c77,''),"\t",COALESCE(_c78,''),"\t",COALESCE(_c79,''),"\t",COALESCE(_c80,''),"\t",COALESCE(_c81,'')) as ColumnCombined
                      FROM AVALON_HPCLAIM_SPLITS
                      WHERE _c1 IN (SELECT DISTINCT ClaimNumber FROM ClaimList)
                        AND _c0 = 'CHD'

                      UNION 

                      SELECT 
                       _c0 as RecordType
                       ,REGEXP_REPLACE(_c1,"[a-zA-Z]","") as ClaimNumber
                       --,REGEXP_EXTRACT(_c1,"\\d+",0) as ClaimNumber
                       ,3 as RecordTypeOrderID
                       ,CAST(_c2 as INT) as ClaimLineNumber
                       ,CONCAT(COALESCE(_c0,''),"\t",COALESCE(_c1,''),"\t",COALESCE(_c2,''),"\t",COALESCE(_c3,''),"\t",COALESCE(_c4,''),"\t",COALESCE(_c5,''),"\t"
                         ,COALESCE(_c6,''),"\t",COALESCE(_c7,''),"\t",COALESCE(_c8,''),"\t",COALESCE(_c9,''),"\t",COALESCE(_c10,''),"\t",COALESCE(_c11,''),"\t"
                         ,COALESCE(_c12,''),"\t",COALESCE(_c13,''),"\t",COALESCE(_c14,''),"\t",COALESCE(_c15,''),"\t",COALESCE(_c16,''),"\t",COALESCE(_c17,''),"\t"
                         ,COALESCE(_c18,''),"\t",COALESCE(_c19,''),"\t",COALESCE(_c20,''),"\t",COALESCE(_c21,''),"\t",COALESCE(_c22,''),"\t",COALESCE(_c23,''),"\t"
                         ,COALESCE(_c24,''),"\t",COALESCE(_c25,''),"\t",COALESCE(_c26,''),"\t",COALESCE(_c27,''),"\t",COALESCE(_c28,''),"\t",COALESCE(_c29,''),"\t"
                         ,COALESCE(_c30,''),"\t",COALESCE(_c31,''),"\t",COALESCE(_c32,''),"\t",COALESCE(_c33,''),"\t",COALESCE(_c34,''),"\t",COALESCE(_c35,''),"\t"
                         ,COALESCE(_c36,''),"\t",COALESCE(_c37,''),"\t",COALESCE(_c38,''),"\t",COALESCE(_c39,''),"\t",COALESCE(_c40,''),"\t",COALESCE(_c41,''),"\t"
                         ,COALESCE(_c42,''),"\t",COALESCE(_c43,''),"\t",COALESCE(_c44,''),"\t",COALESCE(_c45,''),"\t",COALESCE(_c46,''),"\t",COALESCE(_c47,''),"\t"
                         ,COALESCE(_c48,''),"\t",COALESCE(_c49,''),"\t",COALESCE(_c50,''),"\t",COALESCE(_c51,''),"\t",COALESCE(_c52,''),"\t",COALESCE(_c53,''),"\t"
                         ,COALESCE(_c54,''),"\t",COALESCE(_c55,''),"\t",COALESCE(_c56,''),"\t",COALESCE(_c57,''),"\t",COALESCE(_c58,''),"\t",COALESCE(_c59,''),"\t"
                         ,COALESCE(_c60,''),"\t",COALESCE(_c61,''),"\t",COALESCE(_c62,''),"\t",COALESCE(_c63,''),"\t",COALESCE(_c64,''),"\t",COALESCE(_c65,''),"\t"
                         ,COALESCE(_c66,''),"\t",COALESCE(_c67,''),"\t",COALESCE(_c68,''),"\t",COALESCE(_c69,''),"\t",COALESCE(_c70,''),"\t",COALESCE(_c71,''),"\t"
                         ,COALESCE(_c72,''),"\t",COALESCE(_c73,''),"\t",COALESCE(_c74,''),"\t",COALESCE(_c75,''),"\t",COALESCE(_c76,''),"\t",COALESCE(_c77,''),"\t"
                         ,COALESCE(_c78,'')) as ColumnCombined
                      FROM AVALON_HPCLAIM_SPLITS
                      WHERE _c1 IN (SELECT DISTINCT ClaimNumber FROM ClaimList) --'WA22158453434'
                        AND _c0 = 'CLN'

                      UNION 

                      SELECT 
                        "FTR" as RecordType
                        ,ClaimNumber
                        ,4 as RecordTypeOrderID
                        ,1 as ClaimLineNumber 
                        ,CONCAT("FTR","\t",FileRecordCount) as ColumnCombined
                       FROM (
                               SELECT 
                                 --MAX(REGEXP_EXTRACT(_c1,"\\d+",0)) as ClaimNumber
                                 MAX(REGEXP_REPLACE(_c1,"[a-zA-Z]","")) as ClaimNumber
                                 ,COUNT(*) as FileRecordCount
                               FROM AVALON_HPCLAIM_SPLITS
                               WHERE _c1 IN (SELECT DISTINCT ClaimNumber FROM ClaimList)
                             )cnt
                    ) A
           ) B 
    ORDER BY ClaimNumber, ORDER_ID
    """).createOrReplaceTempView("CLAIM_TRAILER_VIEW_COMBINED")
    
    spark.sql("""
        SELECT ColumnCombined
        FROM CLAIM_TRAILER_VIEW_COMBINED
    """).write.options(header='False', delimiter='/t', lineSep="\r\n").mode("overwrite").text("abfss://dvu@dlsoipdimaintest2.dfs.core.windows.net/Data/ktran_test/molina/claims/")
    
    delete_rename_file()