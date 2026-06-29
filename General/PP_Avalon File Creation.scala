// Databricks notebook source
// MAGIC %run "./HelperFunctions"

// COMMAND ----------

import com.fasterxml.jackson.module.scala.DefaultScalaModule
import com.fasterxml.jackson.module.scala.ScalaObjectMapper
import com.fasterxml.jackson.databind.ObjectMapper

import java.text.SimpleDateFormat
import java.util.Calendar
import org.apache.spark.SparkConf
import org.apache.spark.sql._
import org.apache.spark.sql.functions._

import com.optum.HelperFunctions._

import spark.implicits._


val jsonMapper = new ObjectMapper with ScalaObjectMapper
jsonMapper.registerModule(DefaultScalaModule)

dbutils.widgets.text("pipelineConfiguration", "", "")
val pipelineConfiguration = HelperFunctions.getJSONStringFromFile(dbutils.widgets.get("pipelineConfiguration"))

dbutils.widgets.text("nodeName", "", "")
val nodeName = dbutils.widgets.get("nodeName")

dbutils.widgets.text("pipelineName", "", "")
val pipelineName = dbutils.widgets.get("pipelineName")

dbutils.widgets.text("localPipelineName", "", "")
val localPipelineName = dbutils.widgets.get("localPipelineName")

dbutils.widgets.text("correlationId", "", "")
val correlationId = dbutils.widgets.get("correlationId")

// Directly below is the previous (depracated) method
// val node = HelperFunctions.getJSONFromPipelineAndNode(pipelineConfiguration, pipelineName, localPipelineName, nodeName, correlationId)

// Directly below are the updated methods for retreiving the correct node from the configuration 
val updatedMap : Map[String, String] = HelperFunctions.updateParameterMap(pipelineConfiguration, pipelineName, correlationId)
val node = HelperFunctions.getNodeFromJSON(pipelineConfiguration, updatedMap, localPipelineName, nodeName)

val tempTableName = node.json.get("tempTableName").get

val global_temp_db = spark.conf.get("spark.sql.globalTempDatabase")
val tempTable = global_temp_db + "." + tempTableName


val tempTableNameOut = node.json.getOrElse("tempTableNameOut",tempTableName)

val dft = spark.table(tempTable)
def replaceNulls(columns:Array[String]):Array[Column]={
    columns.map(c=>{
      when(col(c).isNull, "").otherwise(col(c)).alias(c)
    })
}

val df = dft.select(replaceNulls(dft.columns):_*)
println("test")
display(df)

val avalonFileModule = node.json.get("avalonFileModule").get

      //df.createOrReplaceTempView("tmptable")
val df1 = avalonFileModule match {
  case "MED" => {
    df.coalesce(1).withColumn("tmpcol", concat_ws("\t", coalesce(col("_c0"), lit(""))
        , coalesce(col("_c1"), lit("")), coalesce(col("_c2"), lit("")), coalesce(col("_c3"), lit(""))
        , coalesce(col("_c4"), lit("")), coalesce(col("_c5"), lit("")), coalesce(col("_c6"), lit(""))
        , coalesce(col("_c7"), lit("")), coalesce(col("_c8"), lit("")), coalesce(col("_c9"), lit(""))
        , coalesce(col("_c10"), lit("")), coalesce(col("_c11"), lit("")), coalesce(col("_c12"), lit(""))
        , coalesce(col("_c13"), lit("")), coalesce(col("_c14"), lit("")), coalesce(col("_c15"), lit(""))
        , coalesce(col("_c16"), lit("")), coalesce(col("_c17"), lit("")), coalesce(col("_c18"), lit(""))
        , coalesce(col("_c19"), lit("")), coalesce(col("_c20"), lit("")), coalesce(col("_c21"), lit(""))
        , coalesce(col("_c22"), lit("")), coalesce(col("_c23"), lit("")), coalesce(col("_c24"), lit(""))
        , coalesce(col("_c25"), lit("")), coalesce(col("_c26"), lit("")), coalesce(col("_c27"), lit(""))
        , coalesce(col("_c28"), lit("")), coalesce(col("_c29"), lit("")), coalesce(col("_c30"), lit(""))
        , coalesce(col("_c31"), lit("")), coalesce(col("_c32"), lit("")), coalesce(col("_c33"), lit(""))
        , coalesce(col("_c34"), lit("")), coalesce(col("_c35"), lit("")), coalesce(col("_c36"), lit(""))
        , coalesce(col("_c37"), lit("")), coalesce(col("_c38"), lit("")), coalesce(col("_c39"), lit(""))
        , coalesce(col("_c40"), lit("")), coalesce(col("_c41"), lit("")), coalesce(col("_c42"), lit(""))
        , coalesce(col("_c43"), lit("")), coalesce(col("_c44"), lit("")), coalesce(col("_c45"), lit(""))
        , coalesce(col("_c46"), lit("")), coalesce(col("_c47"), lit("")), coalesce(col("_c48"), lit(""))
        , coalesce(col("_c49"), lit("")), coalesce(col("_c50"), lit("")), coalesce(col("_c51"), lit(""))
        , coalesce(col("_c52"), lit("")), coalesce(col("_c53"), lit("")), coalesce(col("_c54"), lit(""))
        , coalesce(col("_c55"), lit("")), coalesce(col("_c56"), lit("")), coalesce(col("_c57"), lit(""))
        , coalesce(col("_c58"), lit("")), coalesce(col("_c59"), lit("")), coalesce(col("_c60"), lit(""))
        , coalesce(col("_c61"), lit("")), coalesce(col("_c62"), lit("")), coalesce(col("_c63"), lit(""))
        , coalesce(col("_c64"), lit("")), coalesce(col("_c65"), lit("")), coalesce(col("_c66"), lit(""))
        , coalesce(col("_c67"), lit("")), coalesce(col("_c68"), lit("")), coalesce(col("_c69"), lit(""))
        , coalesce(col("_c70"), lit("")), coalesce(col("_c71"), lit("")), coalesce(col("_c72"), lit(""))
        , coalesce(col("_c73"), lit("")), coalesce(col("_c74"), lit("")), coalesce(col("_c75"), lit(""))
        , coalesce(col("_c76"), lit("")), coalesce(col("_c77"), lit("")), coalesce(col("_c78"), lit(""))
      )).drop("_c1", "_c2", "_c3", "_c4", "_c5", "_c6", "_c7", "_c8", "_c9", "_c10", "_c11", "_c12", "_c13", "_c14", "_c15", "_c16", "_c17", "_c18", "_c19", "_c20", "_c21", "_c22", "_c23", "_c24", "_c25", "_c26", "_c27", "_c28", "_c29", "_c30", "_c31", "_c32", "_c33", "_c34", "_c35", "_c36", "_c37", "_c38", "_c39", "_c40", "_c41", "_c42", "_c43", "_c44", "_c45", "_c46", "_c47", "_c48", "_c49", "_c50", "_c51", "_c52", "_c53", "_c54", "_c55", "_c56", "_c57", "_c58", "_c59", "_c60", "_c61", "_c62", "_c63", "_c64", "_c65", "_c66", "_c67", "_c68", "_c69", "_c70", "_c71", "_c72", "_c73", "_c74", "_c75", "_c76", "_c77", "_c78")
        .withColumn("tmpcol", when(col("_c0") === "CHD", concat_ws("\t", coalesce(col("tmpcol"), lit("")), coalesce(col("_c79"), lit("")), coalesce(col("_c80"), lit("")), coalesce(col("_c81"), lit("")))).otherwise(col("tmpcol")))
    .drop("_c0", "_c79", "_c80", "_c81", "_c82", "tmp_row_num")
    
    //df.show

  }
  case "MEM" => {
        df.coalesce(1).withColumn("tmpcol", concat_ws("\t", coalesce(col("_c0"), lit(""))
        , coalesce(col("_c1"), lit("")), coalesce(col("_c2"), lit("")), coalesce(col("_c3"), lit(""))
        , coalesce(col("_c4"), lit("")), coalesce(col("_c5"), lit("")), coalesce(col("_c6"), lit(""))
        , coalesce(col("_c7"), lit("")), coalesce(col("_c8"), lit("")), coalesce(col("_c9"), lit(""))
        , coalesce(col("_c10"), lit("")), coalesce(col("_c11"), lit("")), coalesce(col("_c12"), lit(""))
        , coalesce(col("_c13"), lit("")), coalesce(col("_c14"), lit("")), coalesce(col("_c15"), lit(""))
        , coalesce(col("_c16"), lit("")), coalesce(col("_c17"), lit("")), coalesce(col("_c18"), lit(""))
        , coalesce(col("_c19"), lit(""))
      )).drop("_c0","_c1", "_c2", "_c3", "_c4", "_c5", "_c6", "_c7", "_c8", "_c9", "_c10", "_c11", "_c12", "_c13", "_c14", "_c15", "_c16", "_c17", "_c18", "_c19")
  }
  case _ => {
    println("Unknown Avalon File Type")
    dbutils.notebook.exit(jsonMapper.writeValueAsString(Map("status" -> "FAILED", "tableName" -> tempTableName)))
    df
  }
}


df1.show(false)

val dateFormat = new SimpleDateFormat("yyyy-MM-dd")

val timeFormat = new SimpleDateFormat("hh:mm:ss")

var healthPlanID = node.json.getOrElse("healthPlanID", "HA01")
var healthPlanTestRegion = node.json.getOrElse("healthPlanTestRegion", "PROSPECT")
var fileType = node.json.getOrElse("fileType", "I")
var version = node.json.getOrElse("version", "v3.0")
var healthPlanIDType = node.json.getOrElse("healthPlanIDType", "")


var headerDf = spark.emptyDataFrame
if(avalonFileModule  == "MEM") {
  headerDf = Seq((("FHD" + "\t" + fileType + "\t" + dateFormat.format(Calendar.getInstance().getTime()) + "\t" + healthPlanID + "\t" + healthPlanIDType + "\t" + version)).toString()).
    toDF("_c0")
}

if(avalonFileModule  == "MED") {
  headerDf = Seq((("FHD" + "\t" + fileType + "\t" + dateFormat.format(Calendar.getInstance().getTime()) + "\t" + timeFormat.format(Calendar.getInstance().getTime()) + "\t" + healthPlanID + "\t" + healthPlanIDType + "\t" + healthPlanTestRegion + "\t" + version)).toString()).
    toDF("_c0")
}
val dfCount = df1.count
val footerDf = Seq((("FTR" + "\t" + dfCount.toString)).toString).toDF("_c0")

headerDf.union(df1).union(footerDf).coalesce(1).createOrReplaceGlobalTempView(tempTableNameOut)
//.write.mode("overwrite").format("text").option("lineSep","\r\n").save(args(2))


dbutils.notebook.exit(jsonMapper.writeValueAsString(Map("status" -> "OK", "tableName" -> tempTableNameOut)))

// COMMAND ----------

