// Databricks notebook source
//Importing common Spark libaries
import org.apache.spark.sql._
import org.apache.spark.sql.types._
import org.apache.spark.sql.functions._
 
import net.liftweb.json._
 
//Importing the DataReader
import com.optum.ivm.DataReader._
import com.optum.ivm.DataReader.MappingUtility._
 
//Importing the Datatransformer
import com.optum.ivm.components.DataTransformer._

//Importing the Data Writer
import com.optum.ivm.DataWriter._

// COMMAND ----------

//parameterMap config
val customerName = "healthfirstpdi"
val pipelineDomain = "prepay-claim-prof"
val containerDataAddress = "abfss://healthfirstpdi@dlsoipdimain"
val containerDataAddress2 = ".dfs.core.windows.net"
val mountConfigsPath = "/dbfs/mnt/dvu/Configs"
val nameOfRawFile = "*instpostpay*.txt"
val dbtable = "PREPAY_PROF_CLAIMS"
val sfURL = "uhgdwaas.east-us-2.azure.snowflakecomputing.com"
val sfUser = "pdi_sf_dev@optum.com"
val sfDatabase = "PDI_DEV_HFST_DB"
val sfSchema = "RAW"
val sfWarehouse = "PDI_DEV_LOADER_XS_WH"
val sfRole = "AR_DEV_PDI_SF_DEV_OPTUM_ROLE"
val runId = "1"
val correlationId = "20240117175020"

//secretList: parameter
val sfPassword = dbutils.secrets.get("keyvault-managed", "pdi-sf-pw") //pass "pdi-sf-dev-pw" to sfpassword

// COMMAND ----------

//JSON string definging a data object
val dataObjectJsonString: String = s"""{

    "filePath": "abfss://${{{customerName}}}@dlsoipdimaintest2.dfs.core.windows.net/${{{pipelineDomain}}}/${{{correlationId}}}/raw/*profprepay*.txt",
    "fileType": "fixedWidth",
    "mappingPath": "${{{mountConfigsPath}}}/healthfirstpdi/postpay-claim-prof/layout/Mapping_RAW_claim_p_test.csv",
    "name": "prof_claim",
    "typeParameters": {
        "dataSourceColumnName":"LOAD_FILE_NAME"


      
    }
}"""
 
val dataObject: DataObject = DataReader.parseDataObject(dataObjectJsonString)
val df: Dataset[Row] = DataReader.readDataObject(dataObject, spark)

//display(df)


// COMMAND ----------

// A previously loaded view named testView
df.createOrReplaceGlobalTempView(s"${{{correlationId}}}_HealthfirstProfClaims")

val dataObjectJsonString: String = s"""{
    "filePath": "",
    "fileType": "view",
    "mappingPath": "",
    "name": "bcn_claims_data",
    "typeParameters": {
        "globalOrLocalView":"global",
        "tempTableName":"${{{correlationId}}}_HealthfirstProfClaims",
    }
}"""

val dataObject: DataObject = DataReader.parseDataObject(dataObjectJsonString)
val viewDf: Dataset[Row] = DataReader.readDataObject(dataObject, spark)
//display(viewDf)

// COMMAND ----------

//JSON string defining a data object
val dataObjectsJsonString: String = s"""
{
    "dataObjects": [
            {
                "alias": "Store one column value into another",
                "functionName": "dataTransformation",
                "functionParameters": {
                    "columnArray": "DOB",
                    "queryExpression": "TO_DATE(CAST(UNIX_TIMESTAMP(DOB, 'yyyyMMdd') AS TIMESTAMP))"
                }
            },
            {
                "alias": "Store one column value into another",
                "functionName": "dataTransformation",
                "functionParameters": {
                    "columnArray": "DOS_FROM",
                    "queryExpression": "TO_DATE(CAST(UNIX_TIMESTAMP(DOS_FROM, 'yyyyMMdd') AS TIMESTAMP))"
                }
            },
            {
                "alias": "Store one column value into another",
                "functionName": "dataTransformation",
                "functionParameters": {
                    "columnArray": "DOS_TO",
                    "queryExpression": "TO_DATE(CAST(UNIX_TIMESTAMP(DOS_TO, 'yyyyMMdd') AS TIMESTAMP))"
                }
            },
            {
                "alias": "Store one column value into another",
                "functionName": "dataTransformation",
                "functionParameters": {
                    "columnArray": "PAID_DATE",
                    "queryExpression": "TO_DATE(CAST(UNIX_TIMESTAMP(PAID_DATE, 'yyyyMMdd') AS TIMESTAMP))"
                }
            },
            {
                "alias": "Store one column value into another",
                "functionName": "dataTransformation",
                "functionParameters": {
                    "columnArray": "DATE_RECEIVED_CLIENT",
                    "queryExpression": "TO_DATE(CAST(UNIX_TIMESTAMP(DATE_RECEIVED_CLIENT, 'yyyyMMdd') AS TIMESTAMP))"
                }
            },
            {
                "alias": "Create CORRELATION_ID column",
                "functionName": "dataTransformation",
                "functionParameters": {
                    "columnArray": "CORRELATION_ID",
                    "queryExpression": "${{{correlationId}}}"
                }
            },
            {
                "alias": "Create RUN_ID column",
                "functionName": "dataTransformation",
                "functionParameters": {
                    "columnArray": "RUN_ID",
                    "queryExpression": "${{{runId}}}"
                }
            },
        ]
}  
"""

//Parse the data object and store it
val transformationDataObject = com.optum.ivm.components.DataTransformer.DataTransformer.parseDataObject(dataObjectsJsonString)

//Perform configured transformations on a provided dataset
val viewTransformedDf = com.optum.ivm.components.DataTransformer.DataTransformer.performTransformations(spark, viewDf, transformationDataObject)

//Display the dataset
//display(viewTransformedDf)

// COMMAND ----------

//JSON string definging a data object
val dataObjectJsonString: String = s"""{
    "filePath": "${{{sfDatabase}}}.${{{dbtable}}}",
    "fileType": "snowflake",
    "mappingPath": "",
    "name": "${{{pipelineDomain}}}",
    "typeParameters": {
        "dbtable":"${{{dbtable}}}",
        "sfURL":"${{{sfURL}}}",        
        "sfUser":"${{{sfUser}}}",   
        "sfPassword":"${{{sfPassword}}}",     
        "sfDatabase":"${{{sfDatabase}}}",
        "sfSchema":"${{{sfSchema}}}",
        "sfWarehouse":"${{{sfWarehouse}}}",
        "sfRole":"${{{sfRole}}}",
        "generateColumnMap":"true",
        "shouldAppend":"true",
    }
}"""
 
val dataObject = DataWriter.parseDataObject(dataObjectJsonString)
DataWriter.writeDataObject(dataObject, spark, viewTransformedDf)