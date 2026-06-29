// Databricks notebook source
import org.apache.spark.sql._
import org.apache.spark.sql.types._
import org.apache.spark.sql.functions._

import net.snowflake.spark.snowflake.Utils.SNOWFLAKE_SOURCE_NAME
import net.liftweb.json._

import com.optum.ivm.DataReader._
import com.optum.ivm.components.DataTransformer.{DataTransformer}
import com.optum.ivm.DataWriter._

val correlationId = "3"
val runId = "1"
val envName = "test2"
val pipelineName = "postpay-priorauth"

val customer = "priorauthpdi"

val pathConfigs = "/dbfs/mnt/dvu/Configs/priorauthpdi/postpay-priorauth/"

val containerDVU = "abfss://dvu@dlsoipdimain"
val pathData = ".dfs.core.windows.net/Data/practiceextend/postpay-priorauth/"

val containerCustomer = "abfss://priorauthpdi@dlsoipdimain"
val pathRaw = ".dfs.core.windows.net/postpay-priorauth/"

val patientEventTableName = "PRIOR_AUTH"
val providerTableName = "PROVIDER"
val serviceLevelTableName = "SERVICE_LEVEL"
val traceTableName = "AUTHORIZATION_REFERENCE_TRACE"
val databaseHostUrl = "uhgdwaas.east-us-2.azure.snowflakecomputing.com"
val username = "pdi_sf_dev@optum.com"
val password = dbutils.secrets.get("keyvault-managed", "pdi-sf-dev-pw")
val databaseName = "PDI_DEV_COMMERCIAL_DB"
val schemaName = "CDM"
val warehouseName = "PDI_DEV_LOADER_XS_WH"
val roleName = "AR_DEV_PDI_SF_DEV_OPTUM_ROLE"


// COMMAND ----------

// MAGIC %md
// MAGIC
// MAGIC # DR_Read_Raw

// COMMAND ----------

val doRaw = s"""{
    "filePath": "${{{containerCustomer}}}${{{envName}}}${{{pathRaw}}}${{{correlationId}}}/raw/*.txt",
    "fileType": "csv",
    "mappingPath": "",
    "name": "testfile",
    "typeParameters": {
      "header":"false"
      "sep":"b@d"
    }
}"""

val dfDR_Raw = DataReader.readDataObject(DataReader.parseDataObject(doRaw), spark)

// COMMAND ----------

// MAGIC %md
// MAGIC
// MAGIC # DT_Split_Segments

// COMMAND ----------

val doDT_SplitSegments = s"""
{
  "dataObjects": [
      {
        "alias": "generate temp column",
        "functionName": "dataTransformation",
        "functionParameters": 
        {
            "columnArray":"temp",
            "queryExpression": "split(_c0, '[|]')"
        }
      },
      {
        "alias": "generate len column",
        "functionName": "dataTransformation",
        "functionParameters": 
        {
            "columnArray":"len",
            "queryExpression": "size(temp)"
        }
      },
      {
            "alias": "Filter on desired segments",
            "functionName": "filterData",
            "functionParameters": 
            {
                "whereClause": "substring(_c0, 1, 1) in ('A', 'V', 'U')"
            }
      },
      {
          "alias": "rename _c0 -> value",
          "functionName": "columnRenameOrDropOrSelect",
          "functionParameters": {
              "originalColArray": "_c0",
              "renameColArray": "value"
          }
      },
      {
        "alias": "Split array into many columns",
        "functionName":"generateMultipleColumnsFromArray",
        "functionParameters": 
        {
            "predefinedSizeColumn":"len",
            "columnName":"temp",
            "targetColumnName":"_c"
        }
      },
      {
            "alias": "map to real column names",
            "functionName": "columnRenameOrDropOrSelect",
            "functionParameters": {
                "originalColArray": "_c0,_c1,_c2,_c3,_c4,_c5,_c6,_c7,_c8,_c9,_c10,_c11,_c12,_c13,_c14,_c15,_c16,_c17,_c18,_c19,_c20,_c21,_c22,_c23,_c24,_c25,_c26,_c27,_c28,_c29,_c30,_c31,_c32,_c33,_c34,_c35,_c36,_c37,_c38,_c39,_c40,_c41,_c42,_c43,_c44,_c45,_c46,_c47,_c48,_c49,_c50,_c51,_c52,_c53,_c54,_c55,_c56",
                "renameColArray": "RECORD_TYPE,VENDOR_RECORD_NUMBER,CARE_TYPE,PRIOR_AUTH_REVIEW_TYPE,PLACE_OF_SERVICE,SPECIAL_PRIORITY_PROCESSING,AUTH_ID,SUBSCRIBER_ID_NUMBER,PATIENT_ID,PATIENT_SEX,PATIENT_RELATIONSHIP,PATIENT_DOB,PATIENT_LAST_NAME,PATIENT_FIRST_NAME,RENDERING_PROVIDER_ID,RENDERING_ID_NPI,RENDERING_ID_TAX_ID,RENDERING_PROVIDER_FIRST,RENDERING_PROVIDER_LAST,RENDERING_PROVIDER_ADDRESS,RENDERING_PROVIDER_ADDRESS_2,RENDERING_PROVIDER_CITY,RENDERING_PROVIDER_STATE,RENDERING_PROVIDER_ZIP_CODE,RENDERING_PROVIDER_TELEPHONE,RENDERING_PROVIDER_EMAIL,RENDERING_PROVIDER_FAX,ORDERING_PROVIDER_ID,ORDERING_ID_NPI,ORDERING_ID_TAX_ID,ORDERING_PROVIDER_FIRST,ORDERING_PROVIDER_LAST,ORDERING_PROVIDER_ADDRESS,ORDERING_PROVIDER_ADDRESS_2,ORDERING_PROVIDER_CITY,ORDERING_PROVIDER_STATE,ORDERING_PROVIDER_ZIP_CODE,ORDERING_PROVIDER_TELEPHONE,ORDERING_PROVIDER_EMAIL,ORDERING_PROVIDER_FAX,CONTACT_DATE,BEGIN_DATE_OF_SERVICE,END_DATE_OF_SERVICE,ICD_INDICATOR,DIAGNOSIS_CODE_1,DIAGNOSIS_CODE_2,DIAGNOSIS_CODE_3,DIAGNOSIS_CODE_4,DIAGNOSIS_CODE_5,DIAGNOSIS_CODE_6,DIAGNOSIS_CODE_7,DIAGNOSIS_CODE_8,DIAGNOSIS_CODE_9,DIAGNOSIS_CODE_10,DIAGNOSIS_CODE_11,DIAGNOSIS_CODE_12,PROCEDURE_CODE_DETAILS"
            }
      },
      {
          "alias": "generate uuid column",
          "functionName": "dataTransformation",
          "functionParameters": 
          {
              "columnArray":"UUID",
              "queryExpression": "uuid()"
          }
      },
      {
          "alias": "Split proc code details",
          "functionName": "dataTransformation",
          "functionParameters": 
          {
              "columnArray":"procCodesSplit",
              "queryExpression": "split(PROCEDURE_CODE_DETAILS, '\\\\\\\\^')"
          }
      },
      {
          "alias": "get proc code date out of details",
          "functionName": "dataTransformation",
          "functionParameters": 
          {
              "columnArray":"procCodeDate",
              "queryExpression": "element_at(split(PROCEDURE_CODE_DETAILS, '~'), -1)"
          }
      },
      {
          "alias": "generate proc code array",
          "functionName": "dataTransformation",
          "functionParameters": 
          {
              "columnArray":"PROCEDURE_CODE_ARRAY",
              "queryExpression": "explode(procCodesSplit)"
          }
      },
      {
          "alias": "split proc code array by element",
          "functionName": "dataTransformation",
          "functionParameters": 
          {
              "columnArray":"procTemp",
              "queryExpression": "split(PROCEDURE_CODE_ARRAY, '~')"
          }
      },
      {
          "alias": "set proc code array length to 8",
          "functionName": "dataTransformation",
          "functionParameters": 
          {
              "columnArray":"procLen",
              "queryExpression": "8"
          }
      },
      {
        "alias": "Split array into many columns",
        "functionName":"generateMultipleColumnsFromArray",
        "functionParameters": 
        {
            "predefinedSizeColumn":"procLen",
            "columnName":"procTemp",
            "targetColumnName":"_c"
        }
      },
      {
            "alias": "map to real column names",
            "functionName": "columnRenameOrDropOrSelect",
            "functionParameters": {
                "originalColArray": "_c0,_c1,_c2,_c3,_c4,_c5,_c6,_c7",
                "renameColArray": "PROCEDURE_CODE,ZCODE_FIELD,PROCEDURE_DECISION,PROCEDURE_DECISION_REASON,PROCEDURE_REQUESTED_UNITS,PROCEDURE_APPROVED_UNITS,PROCEDURE_DENIED_UNITS,DECISION_DATE"
            }
      },
      {
          "alias": "set proc code array length to 10",
          "functionName": "dataTransformation",
          "functionParameters": 
          {
              "columnArray":"PAYER_ID",
              "queryExpression": "9060"
          }
      },
      {
          "alias": "set proc code array length to 10",
          "functionName": "dataTransformation",
          "functionParameters": 
          {
              "columnArray":"VENDOR_ID",
              "queryExpression": "1"
          }
      },
      {
          "alias": "set proc code array length to 10",
          "functionName": "dataTransformation",
          "functionParameters": 
          {
              "columnArray":"DECISION_DATE",
              "queryExpression": "case when TRIM(DECISION_DATE) = '' THEN procCodeDate ELSE DECISION_DATE END"
          }
      },
      {
            "alias": "map to real column names",
            "functionName": "columnRenameOrDropOrSelect",
            "functionParameters": {
                "renameColArray": "PRIOR_AUTH_ID,CERTIFICATION_TYPE,AUTH_ADMIN_REF_NUM,LEVEL_OF_SERVICE,PRIOR_AUTH_REVIEW_TYPE,FACILITY_POS_CODE,SPECIAL_PRIORITY_PROCESSING,PRIOR_AUTH_NUM,SUBSCRIBER_ID_NUM,DEPENDENT_ID_NUM,SUBSCRIBER_GENDER,DEPENDENT_RELATION_TO_SUBSCRIBER,SUBSCRIBER_DOB,SUBSCRIBER_LAST_ORG_NAME,SUBSCRIBER_FIRST_NAME,REND_PROV_CARRIER_ASSIGNED_NUM,REND_PROV_NPI,REND_PROV_EMPLOYER_ID_NUM,REND_PROV_FIRST_NAME,REND_PROV_LAST_ORG_NAME,REND_PROV_ADDRESS_LINE,REND_PROV_ADDRESS_LINE2,REND_PROV_ADDRESS_CITY,REND_PROV_ADDRESS_STATE,REND_PROV_ADDRESS_POSTAL_CODE,REND_PROV_TEL_NUM,REND_PROV_EMAIL,REND_PROV_FAX_NUM,ORD_PROV_CARRIER_ASSIGNED_NUM,ORD_PROV_NPI,ORD_PROV_EMPLOYER_ID_NUM,ORD_PROV_FIRST_NAME,ORD_PROV_LAST_ORG_NAME,ORD_PROV_ADDRESS_LINE,ORD_PROV_ADDRESS_LINE2,ORD_PROV_ADDRESS_CITY,ORD_PROV_ADDRESS_STATE,ORD_PROV_ADDRESS_POSTAL_CODE,ORD_PROV_TEL_NUM,ORD_PROV_EMAIL,ORD_PROV_FAX_NUM,AUTH_TRANSACTION_DATE,PA_START_DATE,PA_END_DATE,DIAG1_TYPE,DIAG1_CODE,DIAG2_CODE,DIAG3_CODE,DIAG4_CODE,DIAG5_CODE,DIAG6_CODE,DIAG7_CODE,DIAG8_CODE,DIAG9_CODE,DIAG10_CODE,DIAG11_CODE,DIAG12_CODE,PROF_PROCEDURE_CODE,VENDOR_ZCODE_FIELD,PA_ACTION_OUTCOME_CODE,REVIEW_REASON_CODE,PROF_UNIT_REQUESTED_COUNT,PROF_UNIT_APPROVED_COUNT,PROF_UNIT_DENIED_COUNT,CERTIFICATION_ISSUE_DATE,INSURANCE_COMPANY_ID,VENDOR_ID",
                "originalColArray": "UUID,RECORD_TYPE,VENDOR_RECORD_NUMBER,CARE_TYPE,PRIOR_AUTH_REVIEW_TYPE,PLACE_OF_SERVICE,SPECIAL_PRIORITY_PROCESSING,AUTH_ID,SUBSCRIBER_ID_NUMBER,PATIENT_ID,PATIENT_SEX,PATIENT_RELATIONSHIP,PATIENT_DOB,PATIENT_LAST_NAME,PATIENT_FIRST_NAME,RENDERING_PROVIDER_ID,RENDERING_ID_NPI,RENDERING_ID_TAX_ID,RENDERING_PROVIDER_FIRST,RENDERING_PROVIDER_LAST,RENDERING_PROVIDER_ADDRESS,RENDERING_PROVIDER_ADDRESS_2,RENDERING_PROVIDER_CITY,RENDERING_PROVIDER_STATE,RENDERING_PROVIDER_ZIP_CODE,RENDERING_PROVIDER_TELEPHONE,RENDERING_PROVIDER_EMAIL,RENDERING_PROVIDER_FAX,ORDERING_PROVIDER_ID,ORDERING_ID_NPI,ORDERING_ID_TAX_ID,ORDERING_PROVIDER_FIRST,ORDERING_PROVIDER_LAST,ORDERING_PROVIDER_ADDRESS,ORDERING_PROVIDER_ADDRESS_2,ORDERING_PROVIDER_CITY,ORDERING_PROVIDER_STATE,ORDERING_PROVIDER_ZIP_CODE,ORDERING_PROVIDER_TELEPHONE,ORDERING_PROVIDER_EMAIL,ORDERING_PROVIDER_FAX,CONTACT_DATE,BEGIN_DATE_OF_SERVICE,END_DATE_OF_SERVICE,ICD_INDICATOR,DIAGNOSIS_CODE_1,DIAGNOSIS_CODE_2,DIAGNOSIS_CODE_3,DIAGNOSIS_CODE_4,DIAGNOSIS_CODE_5,DIAGNOSIS_CODE_6,DIAGNOSIS_CODE_7,DIAGNOSIS_CODE_8,DIAGNOSIS_CODE_9,DIAGNOSIS_CODE_10,DIAGNOSIS_CODE_11,DIAGNOSIS_CODE_12,PROCEDURE_CODE,ZCODE_FIELD,PROCEDURE_DECISION,PROCEDURE_DECISION_REASON,PROCEDURE_REQUESTED_UNITS,PROCEDURE_APPROVED_UNITS,PROCEDURE_DENIED_UNITS,DECISION_DATE,PAYER_ID,VENDOR_ID"
            }
      },
      {
          "alias": "Set initial run id - hardcoded at the moment",
          "functionName": "dataTransformation",
          "functionParameters": 
          {
              "columnArray":"RUN_ID",
              "queryExpression": "1"
          }
      },
      {
          "alias": "Generate Null columns",
          "functionName": "dataTransformation",
          "functionParameters": 
          {
              "columnArray":"PREV_REVIEW_AUTH_NUM,SUBSCRIBER_MIDDLE_NAME,DEPENDENT_MIDDLE_NAME,DIAG1_DATE,DIAG2_DATE,DIAG2_TYPE,DIAG3_DATE,DIAG3_TYPE,DIAG4_DATE,DIAG4_TYPE,DIAG5_DATE,DIAG5_TYPE,DIAG6_DATE,DIAG6_TYPE,DIAG7_DATE,DIAG7_TYPE,DIAG8_DATE,DIAG8_TYPE,DIAG9_DATE,DIAG9_TYPE,DIAG10_DATE,DIAG10_TYPE,DIAG11_DATE,DIAG11_TYPE,DIAG12_DATE,DIAG12_TYPE,EVENT_CORRELATION_ID,PROV_MIDDLE_NAME,VEND_MEM_COMM_TYPE,VEND_MEM_COMM_DATE,VEND_PROV_COMM_TYPE,VEND_PROV_COMM_DATE,VEND_P2P_REQ_RECV_DATE,VEND_P2P_REV_TO_MD,VEND_P2P_REV_COMP_MD,VEND_P2P_DECISION_UPDATE_DATE,VEND_P2P_LETTER_SENT_DATE",
              "queryExpression": "''"
          }
      },
      {
          "alias": "Set DEPENDENT_LAST_ORG_NAME",
          "functionName": "dataTransformation",
          "functionParameters": 
          {
              "columnArray":"DEPENDENT_LAST_ORG_NAME",
              "queryExpression": "SUBSCRIBER_LAST_ORG_NAME"
          }
      },
      {
          "alias": "Set DEPENDENT_FIRST_NAME",
          "functionName": "dataTransformation",
          "functionParameters": 
          {
              "columnArray":"DEPENDENT_FIRST_NAME",
              "queryExpression": "SUBSCRIBER_FIRST_NAME"
          }
      },
      {
          "alias": "Set DEPENDENT_DOB",
          "functionName": "dataTransformation",
          "functionParameters": 
          {
              "columnArray":"DEPENDENT_DOB",
              "queryExpression": "SUBSCRIBER_DOB"
          }
      },
      {
          "alias": "Set DEPENDENT_GENDER",
          "functionName": "dataTransformation",
          "functionParameters": 
          {
              "columnArray":"DEPENDENT_GENDER",
              "queryExpression": "SUBSCRIBER_GENDER"
          }
      }

  ]
}
"""
val tDT_SplitSegments = com.optum.ivm.components.DataTransformer.DataTransformer.parseDataObject(doDT_SplitSegments)
val dfDT_SplitSegments = com.optum.ivm.components.DataTransformer.DataTransformer.performTransformations(spark, dfDR_Raw, tDT_SplitSegments)
display(dfDT_SplitSegments)

// COMMAND ----------

dfDT_SplitSegments

// COMMAND ----------

// MAGIC %md
// MAGIC
// MAGIC # DT_Patient_Event

// COMMAND ----------

val doDT_PatientEvent = s"""
{
  "dataObjects": [
      
      {
            "alias": "Select patient event fields",
            "functionName": "columnRenameOrDropOrSelect",
            "functionParameters": {
                "selectColArray": "PRIOR_AUTH_ID,VENDOR_ID,INSURANCE_COMPANY_ID,PRIOR_AUTH_NUM,AUTH_ADMIN_REF_NUM,PREV_REVIEW_AUTH_NUM,AUTH_TRANSACTION_DATE,SUBSCRIBER_ID_NUM,SUBSCRIBER_LAST_ORG_NAME,SUBSCRIBER_FIRST_NAME,SUBSCRIBER_MIDDLE_NAME,SUBSCRIBER_DOB,SUBSCRIBER_GENDER,DEPENDENT_ID_NUM,DEPENDENT_LAST_ORG_NAME,DEPENDENT_FIRST_NAME,DEPENDENT_MIDDLE_NAME,DEPENDENT_DOB,DEPENDENT_GENDER,DEPENDENT_RELATION_TO_SUBSCRIBER,CERTIFICATION_TYPE,FACILITY_POS_CODE,LEVEL_OF_SERVICE,PA_START_DATE,PA_END_DATE,DIAG1_CODE,DIAG1_DATE,DIAG1_TYPE,DIAG2_CODE,DIAG2_DATE,DIAG2_TYPE,DIAG3_CODE,DIAG3_DATE,DIAG3_TYPE,DIAG4_CODE,DIAG4_DATE,DIAG4_TYPE,DIAG5_CODE,DIAG5_DATE,DIAG5_TYPE,DIAG6_CODE,DIAG6_DATE,DIAG6_TYPE,DIAG7_CODE,DIAG7_DATE,DIAG7_TYPE,DIAG8_CODE,DIAG8_DATE,DIAG8_TYPE,DIAG9_CODE,DIAG9_DATE,DIAG9_TYPE,DIAG10_CODE,DIAG10_DATE,DIAG10_TYPE,DIAG11_CODE,DIAG11_DATE,DIAG11_TYPE,DIAG12_CODE,DIAG12_DATE,DIAG12_TYPE,VEND_MEM_COMM_TYPE,VEND_MEM_COMM_DATE,VEND_PROV_COMM_TYPE,VEND_PROV_COMM_DATE,VEND_P2P_REQ_RECV_DATE,VEND_P2P_REV_TO_MD,VEND_P2P_REV_COMP_MD,VEND_P2P_DECISION_UPDATE_DATE,VEND_P2P_LETTER_SENT_DATE,EVENT_CORRELATION_ID,RUN_ID"
            }
      },
      {
          "alias": "Distinct",
          "functionName": "distinctData",
          "functionParameters": 
          {
          }
      }

  ]
}
"""

val tDT_PatientEvent = com.optum.ivm.components.DataTransformer.DataTransformer.parseDataObject(doDT_PatientEvent)
val dfDT_PatientEvent = com.optum.ivm.components.DataTransformer.DataTransformer.performTransformations(spark, dfDT_SplitSegments, tDT_PatientEvent)
display(dfDT_PatientEvent)

// COMMAND ----------

// MAGIC %md
// MAGIC
// MAGIC # DT_Rendering_Provider

// COMMAND ----------

val doDT_RenderingProvider = s"""
{
  "dataObjects": [
      {
          "alias": "Set DEPENDENT_DOB",
          "functionName": "dataTransformation",
          "functionParameters": 
          {
              "columnArray":"PROV_TYPE_ID",
              "queryExpression": "1"
          }
      },
      {
          "alias": "Set DEPENDENT_DOB",
          "functionName": "dataTransformation",
          "functionParameters": 
          {
              "columnArray":"REND_PROV_ENTITY_TYPE_QUALIFIER",
              "queryExpression": "'1'"
          }
      },
      {
            "alias": "Select patient event fields",
            "functionName": "columnRenameOrDropOrSelect",
            "functionParameters": {
                "originalColArray": "PRIOR_AUTH_ID,PROV_TYPE_ID,REND_PROV_ENTITY_TYPE_QUALIFIER,REND_PROV_NPI,REND_PROV_LAST_ORG_NAME,REND_PROV_FIRST_NAME,REND_PROV_MIDDLE_NAME,REND_PROV_EMPLOYER_ID_NUM,REND_PROV_CARRIER_ASSIGNED_NUM,REND_PROV_ADDRESS_LINE,REND_PROV_ADDRESS_LINE2,REND_PROV_ADDRESS_CITY,REND_PROV_ADDRESS_STATE,REND_PROV_ADDRESS_POSTAL_CODE,REND_PROV_TEL_NUM,REND_PROV_FAX_NUM,REND_PROV_EMAIL",
                "renameColArray": "PRIOR_AUTH_ID,PROVIDER_TYPE_ID,PROV_ENTITY_TYPE_QUALIFIER,PROV_NPI,PROV_LAST_ORG_NAME,PROV_FIRST_NAME,PROV_MIDDLE_NAME,PROV_EMPLOYER_ID_NUM,PROV_CARRIER_ASSIGNED_NUM,PROV_ADDRESS_LINE,PROV_ADDRESS_LINE2,PROV_ADDRESS_CITY,PROV_ADDRESS_STATE,PROV_ADDRESS_POSTAL_CODE,PROV_TEL_NUM,PROV_FAX_NUM,PROV_EMAIL"
            }
      },
      {
            "alias": "Select patient event fields",
            "functionName": "columnRenameOrDropOrSelect",
            "functionParameters": {
                "selectColArray": "PRIOR_AUTH_ID,PROVIDER_TYPE_ID,PROV_ENTITY_TYPE_QUALIFIER,PROV_NPI,PROV_LAST_ORG_NAME,PROV_FIRST_NAME,PROV_MIDDLE_NAME,PROV_EMPLOYER_ID_NUM,PROV_CARRIER_ASSIGNED_NUM,PROV_ADDRESS_LINE,PROV_ADDRESS_LINE2,PROV_ADDRESS_CITY,PROV_ADDRESS_STATE,PROV_ADDRESS_POSTAL_CODE,PROV_TEL_NUM,PROV_FAX_NUM,PROV_EMAIL"
            }
      },
      {
          "alias": "Distinct",
          "functionName": "distinctData",
          "functionParameters": 
          {
          }
      }

  ]
}
"""
val tDT_RenderingProvider = com.optum.ivm.components.DataTransformer.DataTransformer.parseDataObject(doDT_RenderingProvider)
val dfDT_RenderingProvider = com.optum.ivm.components.DataTransformer.DataTransformer.performTransformations(spark, dfDT_SplitSegments, tDT_RenderingProvider)
display(dfDT_RenderingProvider)

// COMMAND ----------

// MAGIC %md
// MAGIC
// MAGIC # DT_Ordering_Provider

// COMMAND ----------

val doDT_OrderingProvider = s"""
{
  "dataObjects": [
      {
          "alias": "Set DEPENDENT_DOB",
          "functionName": "dataTransformation",
          "functionParameters": 
          {
              "columnArray":"PROV_TYPE_ID",
              "queryExpression": "2"
          }
      },
      {
          "alias": "Set DEPENDENT_DOB",
          "functionName": "dataTransformation",
          "functionParameters": 
          {
              "columnArray":"ORD_PROV_ENTITY_TYPE_QUALIFIER",
              "queryExpression": "'1'"
          }
      },
      {
            "alias": "Select patient event fields",
            "functionName": "columnRenameOrDropOrSelect",
            "functionParameters": {
                "originalColArray": "PRIOR_AUTH_ID,PROV_TYPE_ID,ORD_PROV_ENTITY_TYPE_QUALIFIER,ORD_PROV_NPI,ORD_PROV_LAST_ORG_NAME,ORD_PROV_FIRST_NAME,ORD_PROV_MIDDLE_NAME,ORD_PROV_EMPLOYER_ID_NUM,ORD_PROV_CARRIER_ASSIGNED_NUM,ORD_PROV_ADDRESS_LINE,ORD_PROV_ADDRESS_LINE2,ORD_PROV_ADDRESS_CITY,ORD_PROV_ADDRESS_STATE,ORD_PROV_ADDRESS_POSTAL_CODE,ORD_PROV_TEL_NUM,ORD_PROV_FAX_NUM,ORD_PROV_EMAIL",
                "renameColArray": "PRIOR_AUTH_ID,PROVIDER_TYPE_ID,PROV_ENTITY_TYPE_QUALIFIER,PROV_NPI,PROV_LAST_ORG_NAME,PROV_FIRST_NAME,PROV_MIDDLE_NAME,PROV_EMPLOYER_ID_NUM,PROV_CARRIER_ASSIGNED_NUM,PROV_ADDRESS_LINE,PROV_ADDRESS_LINE2,PROV_ADDRESS_CITY,PROV_ADDRESS_STATE,PROV_ADDRESS_POSTAL_CODE,PROV_TEL_NUM,PROV_FAX_NUM,PROV_EMAIL"
            }
      },
      {
            "alias": "Select patient event fields",
            "functionName": "columnRenameOrDropOrSelect",
            "functionParameters": {
                "selectColArray": "PRIOR_AUTH_ID,PROVIDER_TYPE_ID,PROV_ENTITY_TYPE_QUALIFIER,PROV_NPI,PROV_LAST_ORG_NAME,PROV_FIRST_NAME,PROV_MIDDLE_NAME,PROV_EMPLOYER_ID_NUM,PROV_CARRIER_ASSIGNED_NUM,PROV_ADDRESS_LINE,PROV_ADDRESS_LINE2,PROV_ADDRESS_CITY,PROV_ADDRESS_STATE,PROV_ADDRESS_POSTAL_CODE,PROV_TEL_NUM,PROV_FAX_NUM,PROV_EMAIL"
            }
      },
      {
          "alias": "Distinct",
          "functionName": "distinctData",
          "functionParameters": 
          {
          }
      }

  ]
}
"""
val tDT_OrderingProvider = com.optum.ivm.components.DataTransformer.DataTransformer.parseDataObject(doDT_OrderingProvider)
val dfDT_OrderingProvider = com.optum.ivm.components.DataTransformer.DataTransformer.performTransformations(spark, dfDT_SplitSegments, tDT_OrderingProvider)
display(dfDT_OrderingProvider)

// COMMAND ----------

// This is handled automatically in the pipeline -- but needs to be simulated from a notebook
dfDT_OrderingProvider.createOrReplaceGlobalTempView(s"${{{correlationId}}}_Ordering_Provider")

// COMMAND ----------

// MAGIC %md
// MAGIC
// MAGIC # DT_Provider

// COMMAND ----------

val doDT_Provider = s"""
{
  "dataObjects": [
      {
          "alias": "Unioning both provider datasets together",
          "functionName": "unionData",
          "functionParameters": 
          {
              "datasetColNamesSame": "true",
              "fileType":"view",
              "globalOrLocalView": "global",
              "tempTableName": "${{{correlationId}}}_Ordering_Provider"
          }
      }

  ]
}
"""
val tDT_Provider = com.optum.ivm.components.DataTransformer.DataTransformer.parseDataObject(doDT_Provider)
val dfDT_Provider = com.optum.ivm.components.DataTransformer.DataTransformer.performTransformations(spark, dfDT_RenderingProvider, tDT_Provider)
display(dfDT_Provider)

// COMMAND ----------

// MAGIC %md
// MAGIC
// MAGIC # DT_Service_Level

// COMMAND ----------

val doDT_ServiceLevel = s"""
{
  "dataObjects": [
      {
          "alias": "Set PROF_PROCEDURE_CODE_QUALIFIER",
          "functionName": "dataTransformation",
          "functionParameters": 
          {
              "columnArray":"PROF_PROCEDURE_CODE_QUALIFIER",
              "queryExpression": "'HC'"
          }
      },
      {
            "alias": "Select patient event fields",
            "functionName": "columnRenameOrDropOrSelect",
            "functionParameters": {
                "selectColArray": "PRIOR_AUTH_ID,PA_ACTION_OUTCOME_CODE,REVIEW_REASON_CODE,CERTIFICATION_ISSUE_DATE,PROF_PROCEDURE_CODE,PROF_PROCEDURE_CODE_QUALIFIER,PROF_UNIT_APPROVED_COUNT,PROF_UNIT_REQUESTED_COUNT,PROF_UNIT_DENIED_COUNT,VENDOR_ZCODE_FIELD"
            }
      }

  ]
}
"""
val tDT_ServiceLevel = com.optum.ivm.components.DataTransformer.DataTransformer.parseDataObject(doDT_ServiceLevel)
val dfDT_ServiceLevel = com.optum.ivm.components.DataTransformer.DataTransformer.performTransformations(spark, dfDT_SplitSegments, tDT_ServiceLevel)
display(dfDT_ServiceLevel)

// COMMAND ----------

// MAGIC %md
// MAGIC
// MAGIC # DT_Auth_Ref_Trace

// COMMAND ----------

val doDT_AuthRefTrace = s"""
{
  "dataObjects": [
      {
          "alias": "Set TRAN_REF_NUM_TRACE_TYPE_CODE",
          "functionName": "dataTransformation",
          "functionParameters": 
          {
              "columnArray":"TRAN_REF_NUM_TRACE_TYPE_CODE",
              "queryExpression": "'1'"
          }
      },
      {
          "alias": "Rename PRIOR_AUTH_NUM -> TRAN_REF_TRACE_NUM",
          "functionName": "dataTransformation",
          "functionParameters": 
          {
              "columnArray":"TRAN_REF_TRACE_NUM",
              "queryExpression": "PRIOR_AUTH_NUM"
          }
      },
      {
            "alias": "Select auth ref trace fields",
            "functionName": "columnRenameOrDropOrSelect",
            "functionParameters": {
                "selectColArray": "PRIOR_AUTH_ID,TRAN_REF_TRACE_NUM,TRAN_REF_NUM_TRACE_TYPE_CODE"
            }
      },
      {
          "alias": "Distinct",
          "functionName": "distinctData",
          "functionParameters": 
          {
          }
      }
  ]
}
"""
val tDT_AuthRefTrace = com.optum.ivm.components.DataTransformer.DataTransformer.parseDataObject(doDT_AuthRefTrace)
val dfDT_AuthRefTrace = com.optum.ivm.components.DataTransformer.DataTransformer.performTransformations(spark, dfDT_SplitSegments, tDT_AuthRefTrace)
display(dfDT_AuthRefTrace)

// COMMAND ----------

val realDW = """
        {
            "pipelineName":"{{{customerName}}}-{{{pipelineName}}}-raw-typed",
            "nodeName":"DW_Write_Raw_Typed_PatientEvent",
            "json":
            {
                "tempTableName":"{{{correlationId}}}_PatientEvent",
                "outputFileName":"{{{sfDatabase}}}.{{{patientEventTableName}}}",
                "dataObject":"{\"filePath\": \"{{{sfDatabase}}}.{{{patientEventTableName}}}\", \"fileType\": \"snowflake\", \"mappingPath\": \"\", \"name\": \"{{{pipelineDomain}}}\", \"typeParameters\": {\"patientEventTableName\":\"{{{dbtable}}}\", \"sfURL\":\"{{{sfURL}}}\", \"sfUser\":\"{{{sfUser}}}\", \"sfPassword\":\"{{{pdi-sf-dev-pw}}}\", \"sfDatabase\":\"{{{sfDatabase}}}\", \"sfSchema\":\"{{{sfSchema}}}\", \"sfWarehouse\":\"{{{sfWarehouse}}}\", \"sfRole\":\"{{{sfRole}}}\", \"generateColumnMap\":\"true\", \"shouldAppend\":\"true\"}}"
            }
        }"""