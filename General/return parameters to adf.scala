// Databricks notebook source
// MAGIC %run "/Shared/HelperFunctions"

// COMMAND ----------

import com.optum.ivm.DataReader.DataReaderCloud
import com.fasterxml.jackson.module.scala.DefaultScalaModule
import com.fasterxml.jackson.module.scala.ScalaObjectMapper
import com.fasterxml.jackson.databind.ObjectMapper
import com.optum.HelperFunctions._

val pipelineConfiguration = HelperFunctions.getJSONStringFromFile("/dbfs/mnt/dvu/Configs/umrpdi/postpay-claim/umrpdi-claim-config.json")
val nodeName = "DR_Prepared_to_JSONLeaf"
val pipelineName = "Prepared_to_JSONLeaf"
val localPipelineName = "Prepared_to_JSONLeaf"
val correlationId = "correlationId"
val runId = "runId"

val depEnvName = sys.env.get("depEnvName").get


// envName should be the name of the environment this notebooks is in (dev/test/test2/stage/prod)
val envName = sys.env.get("envName")

println(envName)
println(depEnvName)
val additionalParameters:Map[String, String] = Map("runId" -> runId, "depEnvName" -> depEnvName)

// Directly below are the updated methods for retreiving the correct node from the configuration 
val updatedMap : Map[String, String] = HelperFunctions.updateParameterMap(pipelineConfiguration, pipelineName, correlationId, envName, additionalParameters)
val node = HelperFunctions.getNodeFromJSON(pipelineConfiguration, updatedMap, localPipelineName, nodeName)

// COMMAND ----------

HelperFunctions.ADFPipelineNode

// COMMAND ----------

val map = (for ((k, v) <- node.json) yield (k, v)).toMap

// COMMAND ----------

val map = (for ((k, v) <- node.json) yield (k, v)).toMap

val jsonMapper = new ObjectMapper with ScalaObjectMapper
jsonMapper.registerModule(DefaultScalaModule)

dbutils.notebook.exit(jsonMapper.writeValueAsString(Map("status" -> "OK") ++ map))

// COMMAND ----------

sys.env.getOrElse("snowflakeEnvName", "")

// COMMAND ----------

