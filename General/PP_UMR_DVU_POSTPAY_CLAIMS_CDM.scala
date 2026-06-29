// Databricks notebook source
//Importing common Spark libaries
import org.apache.spark.sql._
import org.apache.spark.sql.types._
import org.apache.spark.sql.functions._
 
import net.liftweb.json._
 
//Importing the DataReader
import com.optum.ivm.DataReader._
import com.optum.ivm.DataReader.MappingUtility._

// COMMAND ----------

https://dlsoipdimaintest2.blob.core.windows.net/umrpdi/postpay-claim-weekly/1685686099003_M/raw/UMRC_WBWD056P_Med_APR2023_04_20230706055752_20230706_092903.txt

// COMMAND ----------

// MAGIC %python
// MAGIC df= spark.read.format("csv").option("header","True").option("sep","|").csv("abfss://umrpdi@dlsoipdimaintest2.dfs.core.windows.net/postpay-claim-weekly/5/raw/UMRC_WBWD056P_Med_APR2023_04_20230706055752_20230706_092903.txt")
// MAGIC display(df)

// COMMAND ----------

// MAGIC %python
// MAGIC df = spark.read.parquet("abfss://dvu@dlsoipdimaintest2.dfs.core.windows.net/Data/umrpdi/postpay-claim/1685686099004/raw/JSONLeaf.parquet/*")
// MAGIC df.display()
// MAGIC df.count()

// COMMAND ----------

// MAGIC %python
// MAGIC df= spark.read.format("csv").option("header","True").option("sep","|").csv("abfss://umrpdi@dlsoipdimaintest2.dfs.core.windows.net/postpay-claim-weekly/1682006673000/raw/WBWC765P_Med.txt")
// MAGIC display(df)

// COMMAND ----------

https://dlsoipdimaintest2.blob.core.windows.net/dvu/Configs/umrpdi/postpay-claim-weekly/layout/UMRPostPayLayoutMapping_PP.csv

// COMMAND ----------

//parameterMap config
val customerName = "umrpdi"
val pipelineDomain = "claims"
val containerDataAddress = "abfss://umrpdi@dlsoipdimain"
val containerDataAddress2 = ".dfs.core.windows.net"
val mountConfigsPath = "/dbfs/mnt/dvu/Configs"
val nameOfRawFile = "*Med*.txt"
val dbtable = "POSTPAY_CLAIMS_PP_TEST"
val sfURL = "uhgdwaas.east-us-2.azure.snowflakecomputing.com"
val sfUser = "pdi_sf_dev@optum.com"
val sfDatabase = "PDI_DEV_UMR_DB"
val sfSchema = "RAW"
val sfWarehouse = "PDI_DEV_LOADER_XS_WH"
val sfRole = "AR_DEV_PDI_SF_DEV_OPTUM_ROLE"
val runId = "1"
val correlationId = "1682006673000"

//secretList: parameter
val sfPassword = dbutils.secrets.get("keyvault-managed", "pdi-sf-dev-pw") //pass "pdi-sf-dev-pw" to sfpassword

// COMMAND ----------



// COMMAND ----------

//JSON string definging a data object
val dataObjectJsonString: String = s"""{
    "filePath": "abfss://dvu@dlsoipdimaintest2.dfs.core.windows.net/Data/umrpdi/postpay-claim/1685686099004/raw/JSONLeaf.parquet/*",
    "fileType": "parquet",
    "mappingPath": "/dbfs/mnt/dvu/Configs/umrpdi/postpay-claim-weekly/layout/UMR_CDM_schema_tbl_April2023.csv",
    "name": "umr_postpay_data",
    "typeParameters": {
        "header":"false",
        "shouldTrim":"false",
        "dataSourceColumnName":"LOAD_FILE_NAME"
    }
}"""
 
val dataObject: DataObject = DataReader.parseDataObject(dataObjectJsonString)
val df: Dataset[Row] = DataReader.readDataObject(dataObject, spark)

display(df)

// COMMAND ----------

//JSON string definging a data object
val dataObjectJsonString: String = s"""{
    "filePath": "abfss://umrpdi@dlsoipdimaintest2.dfs.core.windows.net/postpay-claim-weekly/1682006673000/raw/WBWC765P_Med.txt",
    "fileType": "csv",
    "mappingPath": "/dbfs/mnt/dvu/Configs/umrpdi/postpay-claim-weekly/layout/UMRPostPayLayoutMapping_PP.csv",
    "name": "umr_postpay_data",
    "typeParameters": {
        "header":"true",
        "sep":"|",
        "shouldTrim":"false",
        "dataSourceColumnName":"LOAD_FILE_NAME"
    }
}"""
 
val dataObject: DataObject = DataReader.parseDataObject(dataObjectJsonString)
val df: Dataset[Row] = DataReader.readDataObject(dataObject, spark)

display(df)

// COMMAND ----------

// A previously loaded view named testView
df.createOrReplaceGlobalTempView("umrPostpayClaimsIngest")

val dataObjectJsonString: String = s"""{
    "filePath": "",
    "fileType": "view",
    "mappingPath": "",
    "name": "umr_postpay_claims_data",
    "typeParameters": {
        "globalOrLocalView":"global",
        "tempTableName":"umrPostpayClaimsIngest",
    }
}"""

val dataObject: DataObject = DataReader.parseDataObject(dataObjectJsonString)
val viewDf: Dataset[Row] = DataReader.readDataObject(dataObject, spark)
display(viewDf)

// COMMAND ----------

// imports

import com.optum.ivm.components.DataTransformer._

// COMMAND ----------

//JSON string defining a data object
val dataObjectsJsonString: String = s"""
{
    "dataObjects": [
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
display(viewTransformedDf)

// COMMAND ----------

import com.optum.ivm.DataWriter._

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

// COMMAND ----------

viewTransformedDf.write.format("snowflake").options(sfOptions)
      .option("columnmap", Map("ADJUSTMENT_TYPE_CODE" -> "ADJUSTMENT_TYPE_CODE",
"ALLOWED_AMOUNT" -> "ALLOWED_AMOUNT",
"CHARGE_SUBMITTED" -> "CHARGE_SUBMITTED",
"CLAIM_ID" -> "CLAIM_ID",
"COINSURANCE" -> "COINSURANCE",
"COPAYMENT" -> "COPAYMENT",
"DATE_OF_BIRTH" -> "DATE_OF_BIRTH",
"DATE_OF_SERVICE" -> "DATE_OF_SERVICE",
"DATE_PAID" -> "DATE_PAID",
"DAYS_SUPPLY" -> "DAYS_SUPPLY",
"DEDUCTIBLE" -> "DEDUCTIBLE",
"DISPENSING_FEE" -> "DISPENSING_FEE",
"FAMILY_ID" -> "FAMILY_ID",
"GENDER_CODE" -> "GENDER_CODE",
"INGREDIENT_COST" -> "INGREDIENT_COST",
"METRIC_QUANTITY_DISPENSED" -> "METRIC_QUANTITY_DISPENSED",
"NDC_NUMBER_CODE" -> "NDC_NUMBER_CODE",
"NET_PAYMENT" -> "NET_PAYMENT",
"ORDERING_PROVIDER_ID" -> "ORDERING_PROVIDER_ID",
"PCP_RESPONSIBILITY_INDICATOR" -> "PCP_RESPONSIBILITY_INDICATOR",
"PROVIDER_ID" -> "PROVIDER_ID",
"RX_DISPENSED_AS_WRITTEN_CODE" -> "RX_DISPENSED_AS_WRITTEN_CODE",
"RX_MAIL_OR_RETAIL_CODE" -> "RX_MAIL_OR_RETAIL_CODE",
"RX_REFILL_NUMBER" -> "RX_REFILL_NUMBER",
"SALES_TAX" -> "SALES_TAX",
"RX_PAYMENT_TIER" -> "RX_PAYMENT_TIER",
"RX_FORMULARY_INDICATOR" -> "RX_FORMULARY_INDICATOR",
"DEPENDENT_SSN" -> "DEPENDENT_SSN",
"ORDERING_PROVIDER_NAME" -> "ORDERING_PROVIDER_NAME",
"ORDERING_PROVIDER_ZIP_CODE" -> "ORDERING_PROVIDER_ZIP_CODE",
"PROVIDER_NPI_NUMBER" -> "PROVIDER_NPI_NUMBER",
"SUB_GROUP_ID" -> "SUB_GROUP_ID",
"RX_WRITTEN_DATE" -> "RX_WRITTEN_DATE",
"SOURCE_OF_PRESCRIPTION" -> "SOURCE_OF_PRESCRIPTION",
"CONTRACT_DE_ID" -> "CONTRACT_DE_ID",
"MEMBER_SUFFIX" -> "MEMBER_SUFFIX",
"MEMBER_RELATIONSHIP_CODE" -> "MEMBER_RELATIONSHIP_CODE",
"DRUG_TYPE" -> "DRUG_TYPE",
"PRICING_BASIS_COST_DETERMINATION" -> "PRICING_BASIS_COST_DETERMINATION",
"IN_NETWORK_INDICATOR" -> "IN_NETWORK_INDICATOR",
"GROUP_ID" -> "GROUP_ID",
"PHARMACY_NPI" -> "PHARMACY_NPI",
"LOAD_FILE_NAME" -> "LOAD_FILE_NAME").toString())
      .mode(SaveMode.Append).save()

// COMMAND ----------

