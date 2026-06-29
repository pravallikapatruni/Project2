// Databricks notebook source
// MAGIC %run "Shared/HelperFunctions"

// COMMAND ----------

import dbutils._
import org.apache.spark.sql._
import org.apache.spark.sql.types._
import org.apache.spark.sql.functions._

import com.fasterxml.jackson.module.scala.DefaultScalaModule
import com.fasterxml.jackson.module.scala.experimental.ScalaObjectMapper
import com.fasterxml.jackson.databind.ObjectMapper

import java.time._

import java.io.{BufferedWriter, FileWriter}

import scala.collection.JavaConverters._
import scala.collection.mutable.ListBuffer
import scala.util.Random

import au.com.bytecode.opencsv.CSVWriter
import scala.io.Source
import com.optum.HelperFunctions._




// Instantiate fields for all input parameters from Datafactory:
dbutils.widgets.text("runId", "1","")
dbutils.widgets.text("pipelineName", "","")
dbutils.widgets.text("correlationId", "","")
dbutils.widgets.text("customer", "","")
dbutils.widgets.text("pipelineRunId", "","")
dbutils.widgets.text("startTime", "","")
dbutils.widgets.text("pipelineConfiguration", "", "")
dbutils.widgets.text("localPipelineName", "", "")
dbutils.widgets.text("nodeName", "", "")


// Get all passed in values from fields declared above:

val runId = dbutils.widgets.get("runId")
val pipelineName = dbutils.widgets.get("pipelineName")
val correlationId = dbutils.widgets.get("correlationId")
val customer = dbutils.widgets.get("customer")
val startTime = dbutils.widgets.get("startTime")
val pipelineRunId = dbutils.widgets.get("pipelineRunId")
val localPipelineName = dbutils.widgets.get("localPipelineName")
val nodeName = dbutils.widgets.get("nodeName")
val pipelineConfiguration = HelperFunctions.getJSONStringFromFile(dbutils.widgets.get("pipelineConfiguration"))

// envName should be the name of the environment this notebooks is in (dev/test/test2/stage/prod)
val envName = sys.env.get("envName")

val additionalParameters:Map[String, String] = Map("runId" -> runId)

// Directly below are the updated methods for retreiving the correct node from the configuration 
val updatedMap : Map[String, String] = HelperFunctions.updateParameterMap(pipelineConfiguration, pipelineName, correlationId, envName, additionalParameters)
val node = HelperFunctions.getNodeFromJSON(pipelineConfiguration, updatedMap, localPipelineName, nodeName)

println(node)
val inputPath = node.json.getOrElse("inputFilePath","")
val fileType = node.json.getOrElse("fileType","text")
val inputFileType = node.json.getOrElse("inputFileType","text")

// Obtain number of executors (total nodes minus one for driver) and total number of cores
val numExecutorCores = ((spark.sparkContext.statusTracker.getExecutorInfos.length - 1)  * java.lang.Runtime.getRuntime.availableProcessors).toString
val numExecutors = (spark.sparkContext.statusTracker.getExecutorInfos.length - 1).toString
//dbutils.notebook.getContext.tags

// Obtain runtime duration, i.e. difference between current instance and passed in start instance
val format = new java.text.SimpleDateFormat("yyyyMMddhhmmss")
val startDate = format.parse(startTime)
val start : LocalDateTime = startDate.toInstant().atZone(ZoneId.systemDefault()).toLocalDateTime()
val now : LocalDateTime = Instant.now().atZone(ZoneId.of("America/Chicago")).toLocalDateTime()
val diff : Duration = Duration.between(start, now)
val duration : String = diff.toString.substring(2).toLowerCase()

// Obtain size of the in output file in Gb  
//val outfilelist = dbutils.fs.ls(outputPath)
//var outputSum = 0f
//for(file <- outfilelist.filter(!_.name.startsWith("_"))) (outputSum += file.size / 1024f / 1024 / 1024)
// Get array of input file names
//val outputNames = for (file <- outfilelist.filter(!_.name.startsWith("_"))) yield file.name

// Obtain size of the in input file in Gb  
val infilelist=dbutils.fs.ls(inputPath)

var inputSum = 0f
for(file <- infilelist.filter(!_.name.startsWith("_"))) (inputSum += file.size / 1024f / 1024 / 1024)
// Get array of input file names
val inputNames = for (file <- infilelist.filter(!_.name.startsWith("_"))) yield file.name

// Count new lines in input files
def count_new_lines(filePath : String): Long = {
  val input_df = spark.read.format(inputFileType).load(filePath)
  input_df.count()
}
var inputFileRecordCount = 0L
for(file <- infilelist.filter(!_.name.startsWith("_"))) (inputFileRecordCount += count_new_lines(file.path))
val inputNumRecords = for (file <- infilelist.filter(!_.name.startsWith("_"))) yield count_new_lines(file.path)


// Count distinct lines in input files
def count_distinct_lines(filePath : String): Long = {
  val distinct_df = spark.read.format(inputFileType).load(filePath)
  distinct_df.distinct.count()
}

var distinctFileRecordCount = 0L
for(file <- infilelist.filter(!_.name.startsWith("_"))) (distinctFileRecordCount += count_distinct_lines(file.path))
//val distinctNumRecords = for (file <- infilelist.filter(!_.name.startsWith("_"))) yield count_distinct_lines(file.path)

// Combine files to single df to check for duplicate records
// val df_all_input_files = pd.DataFrame() #create new DataFrame object
// for(file <- infilelist.filter(!_.name.startsWith("_"))) (df_all_input_files += pd.concat([df_all_input_files, spark.read.format(inputFileType).load(file.path)]))


// Obtain number of records in the output JSON file 
//val df = spark.read.format(fileType).option("header","false").load(outputPath)
//val numRecords = df.count().toString

// Read in existing run metrics file, append currnt run metrics to the end, and write back to the original location
val lines = Source.fromFile("/dbfs/mnt/dvu/Metrics/output_metrics.csv")
val newLine : Array[String] = Array(customer,runId,pipelineName,pipelineRunId,correlationId,duration,inputSum.toString,numExecutors,numExecutorCores)
var master = new ListBuffer[Array[String]]()
for (line <- lines.getLines) {
  val oldLine = line.replace("\"","").split(",")//.map(_.trim.toString)
  master += oldLine.toArray 
}
master += newLine
lines.close()

val outputFileNew = new BufferedWriter(new FileWriter("/dbfs/mnt/dvu/Metrics/output_metrics.csv"))
val csvWriterNew = new CSVWriter(outputFileNew)
val newList = master.asJava

csvWriterNew.writeAll(newList)

csvWriterNew.close()

// COMMAND ----------

def formatSize(sizeInGB : Float): String = {
  if (sizeInGB >= 1f) {
    f"${sizeInGB}%.4f GB"
  } else if (sizeInGB >= 1e-3) {
    f"${sizeInGB * 1e3}%.4f MB"
  } else if (sizeInGB >= 1e-6) {
    f"${sizeInGB * 1e6}%.4f KB"
  } else {
    f"${sizeInGB * 1e9}%.4f B"
  }
}

// COMMAND ----------

val jsonMapper = new ObjectMapper with ScalaObjectMapper
jsonMapper.registerModule(DefaultScalaModule)


dbutils.notebook.exit(jsonMapper.writeValueAsString(Map("customer" -> customer, "runId" ->runId, "pipelineName" ->pipelineName, "pipelineRunId" -> pipelineRunId, "correlationId" -> correlationId,"runTime" -> duration, 
                                                        
                                                        "inputFileNames" -> inputNames.mkString(", "), "inputCountOfFiles" -> inputNames.length.toString, "inputFileSize" -> formatSize(inputSum), "inputFileRecordCount" -> inputNumRecords.mkString(", "),
                                                        "pipelineStartDateTime" -> start.toString,
                                                        "pipelineEndDateTime" -> now.toString,

                                                        "numExecutors" -> numExecutors, "numExecutorCores" -> numExecutorCores)))



// COMMAND ----------

//Archived command to write initial csv file:

// val outputCsvFile = new BufferedWriter(new FileWriter("/dbfs/mnt/dvu/Metrics/output_metrics.csv"))
// val csvWriter = new CSVWriter(outputCsvFile)
// val csvSchema : Array[String] = Array("customer", "runId", "pipelineName", "pipelineRunId","correlationId","runTime", "inputFileSize", "outputFileSize", "numRecords","numExecutors","numExecutorCores")
// var headerList = new ListBuffer[Array[String]]()
// headerList += csvSchema
// val javaHeader = headerList.asJava
// csvWriter.writeAll(javaHeader)
// csvWriter.close()        

// COMMAND ----------


import com.fasterxml.jackson.module.scala.DefaultScalaModule
import com.fasterxml.jackson.module.scala.experimental.ScalaObjectMapper
import com.fasterxml.jackson.databind.ObjectMapper

val jsonMapper = new ObjectMapper with ScalaObjectMapper
jsonMapper.registerModule(DefaultScalaModule)

val customer = "customer"
val runId = "runId"
println(jsonMapper.writeValueAsString(Map("customer" -> customer,"runId" ->runId)))

// COMMAND ----------

