// Databricks notebook source
dbutils.widgets.text("CORRELATION_ID", "1", "")
val CORRELATION_ID = dbutils.widgets.get("CORRELATION_ID")

dbutils.widgets.text("RUN_ID", "1", "")
val RUN_ID = dbutils.widgets.get("RUN_ID")

dbutils.widgets.text("PIPELINE_NAME", "", "")
val PIPELINE_NAME = dbutils.widgets.get("PIPELINE_NAME") 


// COMMAND ----------

// MAGIC %md
// MAGIC # Database and tables

// COMMAND ----------


val masterTableName = s"uhcei.member_master_data"
val sourceTableName = s"uhcei.member_src_data"
val deltaRecordsTableName = s"uhcei.member_delta_extract"
val extractIadpTableName = s"uhcei.member_iadp_extract"
val eidnullTableName = s"uhcei.member_eid_null"

spark.sql(s"""CREATE TABLE IF NOT EXISTS $masterTableName (
  EID STRING,
  memberId STRING,
  memberFirstName STRING,
  memberLastName STRING,
  memberDateOfBirth STRING,
  memberGender STRING,
  memberZip STRING,
  memberState STRING,
  correlationID STRING,
  runId STRING,
  rule STRING,
  rank STRING,
  activeFlag STRING,
  iadpLastUpdatedTs STRING ) USING DELTA """)

spark.sql(s"""CREATE TABLE IF NOT EXISTS $eidnullTableName (
  EID STRING,
  memberId STRING,
  memberFirstName STRING,
  memberLastName STRING,
  memberDateOfBirth STRING,
  memberGender STRING,
  memberZip STRING,
  memberState STRING,
  rule INTEGER,
  iadpLastUpdatedTs STRING ) USING DELTA """)


// COMMAND ----------

// MAGIC %md
// MAGIC # Source Data load

// COMMAND ----------

import org.apache.spark.sql.functions.{col, when, lit, regexp_replace, upper, trim}

val filePaths = Seq(
  s"abfss://dvu@dlsoipdimaintest2.dfs.core.windows.net/Data/uhcpdi-ei/${PIPELINE_NAME}/${CORRELATION_ID}/${RUN_ID}/5.0/Leaf.parquet/*"
)
val uhc_elg_data = spark.read.format("parquet").option("header", "true").option("inferSchema", "true").option("delimiter", "|").load(filePaths: _*).distinct
val uhc_elg_data_view = uhc_elg_data.createOrReplaceTempView("uhc_elg_data_view")
val loadSourceDf = uhc_elg_data.select(
  col("memberId"),
  trim(col("memberFirstName")).alias("memberFirstName"), 
  trim(col("memberLastName")).alias("memberLastName"),
  col("memberDateofBirth"),
  col("memberGender"),
  col("memberZip"),
  col("memberState")
).distinct()

display(uhc_elg_data)
loadSourceDf.write.format("delta").mode(SaveMode.Overwrite).saveAsTable(sourceTableName)


// COMMAND ----------

// MAGIC %md
// MAGIC # Delta records filter

// COMMAND ----------

val masterSelectRecordsdf = spark.table(masterTableName).select("memberId", "memberFirstName", "memberLastName", "memberDateofBirth", "memberGender", "memberZip", "memberState")
val previousRunEidNullRecordsdf = spark.table(eidnullTableName).select("memberId", "memberFirstName", "memberLastName", "memberDateofBirth", "memberGender", "memberZip", "memberState")
val deltaRecordsFromSrcExceptMasterDf = loadSourceDf.except(masterSelectRecordsdf)
deltaRecordsFromSrcExceptMasterDf.write.mode(SaveMode.Overwrite).saveAsTable(deltaRecordsTableName)
val deltaRecordsunionEidnullDf = deltaRecordsFromSrcExceptMasterDf.union(previousRunEidNullRecordsdf)
val memberIDList = deltaRecordsunionEidnullDf.select("MemberId").distinct().collect().map(_.getString(0)).toList

display(deltaRecordsFromSrcExceptMasterDf)

// COMMAND ----------

// MAGIC %md 
// MAGIC # Get Member data from IADP Snowflake DB 
// MAGIC ( First Pass )

// COMMAND ----------

import org.apache.spark.sql._
import scala.util.control.Breaks._
import org.apache.spark.sql.types._


dbutils.secrets.list("keyvault-managed")
var sfpass = dbutils.secrets.get("keyvault-managed", "smartdb-pw").mkString
val sfOptions = Map(
  "sfUrl" -> "uhgdwaas.east-us-2.azure.snowflakecomputing.com",
  "sfUser" -> "pdi_sf_prod@optum.com",
  "sfPassword" -> sfpass,
  "sfDatabase" -> "IADP_PRD_INDIVIDUAL_DB",
  "sfSchema" -> "FOUNDATION",
  "sfWarehouse" -> "PDI_PRD_ANALYST_L_WH",
  "sfRole" -> "AR_PRD_PDI_SF_PROD_OPTUM_ROLE"
)

def chunkList[T](list: List[T], chunkSize: Int): List[List[T]] = {list.grouped(chunkSize).toList}
def executeSnowflakeQuery(query: String, sfOptions: Map[String, String]): DataFrame = {
  spark.read.format("snowflake").option("query", query).options(sfOptions).load()}
def buildQuery (chunk: List[Int]): String = {
  val valueString = chunk.map(_.toString).mkString("'", "', '", "'")
  s""" SELECT DISTINCT 
  IKTAB.INDV_ID AS EID, 
  IKTAB.INDV_KEY_VAL AS INDIVIDUAL_ID, 
  upper(ITAB.FST_NM) as FST_NM,
  upper(ITAB.LST_NM) as LST_NM,
  IKTAB.ACTV,
  ITAB.BTH_DT,
  ITAB.GDR_TYP_CD,
  IPATAB.PST_CD,
  IPATAB.ST_PRVC_CD,
  IKTAB.LST_UPDT_SRC_TMSTMP 
  FROM IADP_PRD_INDIVIDUAL_DB.FOUNDATION.DW_INDV_KEY IKTAB 
  LEFT JOIN IADP_PRD_INDIVIDUAL_DB.FOUNDATION.DW_INDV ITAB ON IKTAB.INDV_ID = ITAB.INDV_ID 
  LEFT JOIN IADP_PRD_INDIVIDUAL_DB.FOUNDATION.DW_INDV_PST_ADR IPATAB ON IKTAB.INDV_ID = IPATAB.INDV_ID 
  WHERE INDV_KEY_TYP_REF_DESC = 'ursulaIds' AND ITAB.ACTV = 'true'and INDV_KEY_VAL IN (${valueString})
  ORDER BY IKTAB.INDV_KEY_VAL,IKTAB.INDV_ID,IKTAB.LST_UPDT_SRC_TMSTMP """ 
}

val chunkSize = 10000
val chunks = chunkList(memberIDList.map(_.toInt), chunkSize) 
var extractDf: DataFrame = null

for (chunk <- chunks) {
  val query = buildQuery(chunk)
  val chunkDf = executeSnowflakeQuery(query, sfOptions)
  if (extractDf == null){
    extractDf = chunkDf
  } else {
    extractDf = extractDf.union(chunkDf)
  }
}
extractDf.write.mode(SaveMode.Overwrite).saveAsTable(extractIadpTableName)

//display(extractDf)


// COMMAND ----------

// MAGIC %md
// MAGIC # Filter Logic to extract EID 

// COMMAND ----------

import org.apache.spark.sql.functions.{expr, upper, trim, substring, when, lit, col}

val tmp_member_delta_source = spark.sql("""
    SELECT DISTINCT 
        memberId,
        memberFirstName,
        memberLastName,
        memberDateofBirth, 
        memberGender,
        memberZip,
        memberState
    FROM 
        uhcei.member_delta_extract
""").createOrReplaceTempView("tmp_member_source")

val tmp_iadp_member_extract = spark.sql("""
    SELECT 
        ACTV,
        EID,
        INDIVIDUAL_ID,
        FST_NM,
        LST_NM,
        BTH_DT,
        GDR_TYP_CD,
        PST_CD,
        TRIM(ST_PRVC_CD) AS ST_PRVC_CD,
        SUBSTRING((LST_UPDT_SRC_TMSTMP), 1, 19) AS LST_UPDT_SRC_TMSTMP
    FROM 
        uhcei.member_iadp_extract
""").createOrReplaceTempView("tmp_iadp_uhcei_extract")

val tmp_iadp_uhcei_match = spark.sql("""
  SELECT DISTINCT *,
    MAX(LST_UPDT_SRC_TMSTMP) OVER (PARTITION BY memberId, EID) AS iadplastupdatedTs
  FROM (
    SELECT 
      src.memberId,
      ext.EID,
      src.memberFirstName ,
      src.memberLastName,
      src.memberDateOfBirth,
      src.memberGender,
      src.memberZip,
      src.memberState,
      ext.ACTV,
      ext.LST_UPDT_SRC_TMSTMP,
      CASE
        WHEN 
          REGEXP_REPLACE(UPPER(TRIM(src.memberFirstName)), "[^a-zA-Z0-9]", '') = REGEXP_REPLACE(UPPER(TRIM(ext.FST_NM)), "[^a-zA-Z0-9]", '') 
          AND REGEXP_REPLACE(UPPER(TRIM(src.memberLastName)), "[^a-zA-Z0-9]", '') = REGEXP_REPLACE(UPPER(TRIM(ext.LST_NM)), "[^a-zA-Z0-9]", '') 
          AND TRIM(src.memberGender) = TRIM(ext.GDR_TYP_CD)
          AND TRIM(src.memberDateOfBirth) = REGEXP_REPLACE(SUBSTRING(TRIM(ext.BTH_DT), 1, 10), '-', '') 
          AND SUBSTRING(TRIM(src.memberZip), 1, 5) = SUBSTRING(TRIM(ext.PST_CD), 1, 5) 
          AND TRIM(src.memberState) = TRIM(ext.ST_PRVC_CD) 
        THEN 1
        WHEN 
          REGEXP_REPLACE(UPPER(TRIM(src.memberFirstName)), "[^a-zA-Z0-9]", '') = REGEXP_REPLACE(UPPER(TRIM(ext.FST_NM)), "[^a-zA-Z0-9]", '') 
          AND REGEXP_REPLACE(UPPER(TRIM(src.memberLastName)), "[^a-zA-Z0-9]", '') = REGEXP_REPLACE(UPPER(TRIM(ext.LST_NM)), "[^a-zA-Z0-9]", '') 
          AND TRIM(src.memberGender) = TRIM(ext.GDR_TYP_CD) 
          AND TRIM(src.memberDateOfBirth) = REGEXP_REPLACE(SUBSTRING(TRIM(ext.BTH_DT), 1, 10), '-', '') 
        THEN 2
        WHEN TRIM(src.memberDateOfBirth) = REGEXP_REPLACE(SUBSTRING(TRIM(ext.BTH_DT), 1, 10), '-', '') 
        THEN 3
        WHEN ext.INDIVIDUAL_ID IS NULL 
        THEN 4
        ELSE 0
      END AS rule
    FROM tmp_member_source src
    LEFT JOIN tmp_iadp_uhcei_extract ext ON TRIM(src.memberId) = TRIM(ext.INDIVIDUAL_ID)
  )
""").createOrReplaceTempView("tmp_iadp_uhcei_match")

val tmp_member_master_data = spark.sql("""
  SELECT DISTINCT memberId, EID, memberFirstName, memberLastName, memberDateOfBirth, memberGender, memberZip, memberState, iadplastupdatedTs, ACTV, rule, 
    dense_rank() OVER (PARTITION BY memberId ORDER BY iadplastupdatedTs desc, rule asc) AS rank
  FROM (
    SELECT memberId, EID, memberFirstName, memberLastName, memberDateOfBirth, memberGender, memberZip, memberState, iadplastupdatedTs, ACTV, rule
    FROM tmp_iadp_uhcei_match WHERE rule = 1
    UNION ALL
    SELECT memberId, EID, memberFirstName, memberLastName, memberDateOfBirth, memberGender, memberZip, memberState, iadplastupdatedTs, ACTV, rule
    FROM tmp_iadp_uhcei_match WHERE rule = 2 AND concat(memberId, EID) NOT IN (SELECT concat(memberId, EID) FROM tmp_iadp_uhcei_match WHERE rule = 1)
    UNION ALL
    SELECT memberId, EID, memberFirstName, memberLastName, memberDateOfBirth, memberGender, memberZip, memberState, iadplastupdatedTs, ACTV, rule
    FROM tmp_iadp_uhcei_match WHERE rule = 3 AND concat(memberId, EID) NOT IN (SELECT concat(memberId, EID) FROM tmp_iadp_uhcei_match WHERE rule IN (1, 2))
  )
""")

// COMMAND ----------

// MAGIC %md 
// MAGIC
// MAGIC # Second request to IADP for null EIDs in first pass
// MAGIC (Second pass)

// COMMAND ----------

import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.functions.{col, regexp_replace}

val edinulls = spark.sql("""
  SELECT 
    memberId, EID,
    memberFirstName, memberLastName,
    REGEXP_REPLACE(memberDateOfBirth, '(\\d{4})(\\d{2})(\\d{2})', '$1-$2-$3') AS memberDateOfBirth, memberGender,
    memberZip, memberState,
    iadplastupdatedTs, ACTV, rule 
  FROM tmp_iadp_uhcei_match 
  WHERE rule = '4'
""").distinct

val edinullsList = edinulls.collect()
if (edinullsList.size > 0){

  def executeSnowflakeQuery(query: String, sfOptions: Map[String, String]): DataFrame = {
    spark.read
      .format("snowflake")
      .options(sfOptions)
      .option("query", query)
      .load()
  }

  def buildSecondPassQuery(members: Seq[Row]): String = {
    val conditions = members.map { member =>
      val memberId = member.getAs[String]("memberId")
      val firstName = member.getAs[String]("memberFirstName")
      val lastName = member.getAs[String]("memberLastName")
      val birthDate = member.getAs[String]("memberDateOfBirth")
      val memberZip = member.getAs[String]("memberZip")
      val memberGender = member.getAs[String]("memberGender")
      val memberState = member.getAs[String]("memberState")

      s"""(Upper(b.FST_NM) = '$firstName' AND Upper(b.LST_NM) = '$lastName' AND SUBSTRING(b.BTH_DT, 1, 10) = '$birthDate' AND b.ACTV = 'true' and (a.SRC_SYS_CD ='UMR' or a.SRC_SYS_CD like 'CDB%') and a.SRC_SYS_CD not in ('CDB_PB','CDB_PH','CDB_UB') )"""
    }.mkString(" OR ")
  
    s"""select distinct b.INDV_ID as EID,b.ACTV,b.FST_NM,b.LST_NM ,b.BTH_DT,b.LST_UPDT_SRC_SYS_TMSTMP from IADP_PRD_INDIVIDUAL_DB.FOUNDATION.DW_INDV b left join IADP_PRD_INDIVIDUAL_DB.FOUNDATION.DW_INDV_KEY a on a.INDV_ID=b.INDV_ID  WHERE $conditions """
  }

  val chunkSize = 100
  val membersSeq = edinullsList.toSeq
  var extractsecDf: DataFrame = null
  val chunks = membersSeq.grouped(chunkSize)

  for (chunk <- chunks) {
    val query = buildSecondPassQuery(chunk)
    val chunkresultDF = executeSnowflakeQuery(query, sfOptions)
    if (extractsecDf == null){
      extractsecDf = chunkresultDF
    } else {
      extractsecDf = extractsecDf.union(chunkresultDF)
    }
  }
  
  extractsecDf.createOrReplaceTempView("extractsecdf_tempview")
}

var eidsExtractfor2ndPass = spark.sql(""" SELECT * from extractsecdf_tempview """)

val edi2ndExtractAliased = edinulls.alias("edisnotnull")
val eidsExtractfor2ndPassAliased = eidsExtractfor2ndPass.alias("eidextracted2ndpass")
var Eidsfor2ndpass = edi2ndExtractAliased.join(eidsExtractfor2ndPassAliased,
  col("edisnotnull.memberFirstName") === upper(col("eidextracted2ndpass.FST_NM")) &&
  col("edisnotnull.memberLastName") === upper(col("eidextracted2ndpass.LST_NM")) &&
  col("edisnotnull.memberDateOfBirth") === substring(trim(col("eidextracted2ndpass.BTH_DT")), 1, 10),
  "inner"
).select(
  col("eidextracted2ndpass.EID"),
  col("edisnotnull.memberId"), 
  col("edisnotnull.memberFirstName"),
  col("edisnotnull.memberLastName"),
  col("edisnotnull.memberDateOfBirth"),
  col("edisnotnull.memberGender"),
  col("edisnotnull.memberZip"),
  col("edisnotnull.memberState"),
  col("eidextracted2ndpass.LST_UPDT_SRC_SYS_TMSTMP").alias("iadplastupdatedTs"),
  col("eidextracted2ndpass.ACTV").alias("activeFlag"),
  col("edisnotnull.rule")
)
display(Eidsfor2ndpass)
Eidsfor2ndpass.write.mode(SaveMode.Overwrite).saveAsTable("uhcei.member_temp_eidnull")

var noEidsfor2ndpass = edinulls.select( col("memberFirstName"),
  col("memberLastName"), 
  col("memberDateOfBirth")).except( eidsExtractfor2ndPass.select(
    upper(col("FST_NM")).alias("memberFirstName"),
    upper(col("LST_NM")).alias("memberLastName"),
    substring(trim(col("BTH_DT")), 1, 10).alias("memberDateOfBirth")
  )).distinct

val noEidsfor2ndpassAliased = noEidsfor2ndpass.alias("noEidsfor2ndpass")

val tempnulldf = edi2ndExtractAliased.join(
  noEidsfor2ndpassAliased,
  col("edisnotnull.memberFirstName") === col("noEidsfor2ndpass.memberFirstName") &&
  col("edisnotnull.memberLastName") === col("noEidsfor2ndpass.memberLastName") &&
  col("edisnotnull.memberDateOfBirth") === col("noEidsfor2ndpass.memberDateOfBirth"),
  "inner"
).select(
  col("edisnotnull.memberId"),
  col("edisnotnull.EID"), 
  col("noEidsfor2ndpass.memberFirstName"),
  col("noEidsfor2ndpass.memberLastName"),
  regexp_replace(substring(trim(col("noEidsfor2ndpass.memberDateOfBirth")), 1, 10), "-", "").alias("memberDateOfBirth"),
  col("edisnotnull.memberGender"),
  col("edisnotnull.memberZip"),
  col("edisnotnull.memberState"),
  col("edisnotnull.iadplastupdatedTs"),
  col("edisnotnull.rule")
).distinct()
display(tempnulldf)
tempnulldf.write.mode(SaveMode.Overwrite).saveAsTable(eidnullTableName)

// COMMAND ----------

// MAGIC %md
// MAGIC # Add records to master table

// COMMAND ----------


val updatedTmpMemberMasterData = tmp_member_master_data
  .select(
    col("memberId"),
    col("memberFirstName"),
    col("memberLastName"),
    col("memberDateOfBirth"),
    col("memberGender"),
    col("memberZip"),
    col("memberState"),
    col("EID"),
    col("ACTV"),
    col("iadplastupdatedTs"),
    col("rule"),
    col("rank")
  )
  .union(
    Eidsfor2ndpass.select(
      col("memberId"),
      col("memberFirstName"),
      col("memberLastName"),
      regexp_replace(substring(trim(col("memberDateOfBirth")), 1, 10), "-", ""),
      col("memberGender"), 
      col("memberZip"),
      col("memberState"),
      col("EID"),
      col("activeFlag"),
      substring(col("iadplastupdatedTs"), 1, 19),
    ).withColumn("rule", lit("4")).withColumn("rank", lit(""))
  )

val finalMasterDF = updatedTmpMemberMasterData.select(
    col("memberId"),
    col("memberFirstName"),
    col("memberLastName"),
    col("memberDateOfBirth"),
    col("memberGender"),
    col("memberZip"),
    col("memberState"),
    col("EID"),
    col("ACTV").alias("activeFlag"),
    col("iadplastupdatedTs"),
    col("rule").cast("string"),
    col("rank").cast("string"))
  .withColumn("correlationID", lit(CORRELATION_ID))
  .withColumn("runId", lit(RUN_ID))

finalMasterDF.write.mode("append").saveAsTable("uhcei.member_master_data")
finalMasterDF.createOrReplaceTempView("finalMasterDF_tempview")

// COMMAND ----------

// MAGIC %md
// MAGIC # Join extracted EIDs to source records on MemberID

// COMMAND ----------

val temp_source = uhc_elg_data.drop("memberMasterId","memberMasteringServiceIdentifier","memberMasteringServiceTenant")
print(temp_source.count)
val loadSourceMemberList = (loadSourceDf.select("memberId").distinct().collect().map(_.getString(0)).toList).map("'" + _ + "'").mkString(",")

val masterData_JoinToSource = spark.sql(s""" SELECT DISTINCT *, MAX(iadplastupdatedTs) OVER (PARTITION BY memberId) AS iadplastupdatedTs FROM (select * from uhcei.member_master_data WHERE memberId IN (${loadSourceMemberList}) and rank = '1' ) """)
print(masterData_JoinToSource.count)

val uhc_elg_data_with_eid = temp_source
  .join(masterData_JoinToSource.dropDuplicates("memberId"),
    temp_source("memberId") === masterData_JoinToSource("memberId"),
    "left_outer")
  .select(
    temp_source("*"),
    masterData_JoinToSource("EID").alias("memberMasterId")
  ).withColumn("memberMasteringServiceIdentifier", lit("IADP")).withColumn("memberMasteringServiceTenant", lit("UHC"))
print(uhc_elg_data_with_eid.count)
display(uhc_elg_data_with_eid.select("memberMasterId"))
uhc_elg_data_with_eid.write.mode(SaveMode.Overwrite).parquet(s"dbfs:/mnt/dvu/Data/uhcpdi-ei/${PIPELINE_NAME}/${CORRELATION_ID}/${RUN_ID}/5.0/masteredLeaf.parquet")

