// Databricks notebook source
import org.apache.spark.sql.functions._
import org.apache.spark.sql.{DataFrame, SaveMode}

// Function to recursively remove empty arrays and objects
def removeEmpty(df: DataFrame): DataFrame = {
  df.schema.fields.foldLeft(df) { (acc, field) =>
    field.dataType match {
      case _: org.apache.spark.sql.types.ArrayType =>
        acc.withColumn(field.name, when(size(col(field.name)) === 0, lit(null)).otherwise(col(field.name)))
      case _: org.apache.spark.sql.types.StructType =>
        acc.withColumn(field.name, when(col(field.name).isNull, lit(null)).otherwise(col(field.name)))
      case _ => acc
    }
  }
}

// Read JSON file into a DataFrame
val filePath = "dbfs:/mnt/dvu/Data/emblemepispdi/pharmacy-eh-monthly/1730224941140/1/5.0/emblemepispdi_cdm_pharmacy_Json.json"
val df = spark.read.json(filePath)

// Apply the function to remove empty arrays and objects
val cleanedDf = removeEmpty(df)

// Write the cleaned DataFrame back to JSON
cleanedDf.write.mode(SaveMode.Overwrite).json("dbfs:/mnt/dvu/Data/sample/provider/00000000/240618/samplepdi_prov_Cleaned_HI.json")

cleanedDf.write.mode(SaveMode.Overwrite).json("dbfs:/mnt/dvu/Data/sample/provider/00000000/240618/samplepdi_prov_Cleaned_F.json")
//display(cleanedDf)

// COMMAND ----------

dbutils.fs.ls("dbfs:/mnt/dvu/Data/emblemepispdi/pharmacy-eh-monthly/1730224941140/1/5.0/")

// COMMAND ----------

// DBTITLE 1,JSONify Bracket Cleaner
import org.apache.spark.sql.functions._
import org.apache.spark.sql.{DataFrame, SaveMode}

//val json = spark.read.json("dbfs:/mnt/dvu/Data/emblemepispdi/pharmacy-eh-monthly/1730224941140/1/5.0/emblemepispdi_cdm_pharmacy_Json.json")
val json = spark.read.format("json").load("dbfs:/mnt/dvu/Data/sample/provider/00000000/240618/samplepdi_prov.json")

cleanedDf.write.mode(SaveMode.Overwrite).json("dbfs:/mnt/dvu/Data/sample/provider/00000000/test/samplepdi_prov_Cleaned_FI.json")
//display(json)

// COMMAND ----------

import org.apache.spark.sql.functions._
import org.apache.spark.sql.{DataFrame, SaveMode}

// Function to remove empty arrays and objects
def removeEmpty(df: DataFrame): DataFrame = {
  df.schema.fields.foldLeft(df) { (acc, field) =>
    field.dataType match {
      case _: org.apache.spark.sql.types.ArrayType =>
        acc.withColumn(field.name, when(size(col(field.name)) === 0, lit(null)).otherwise(col(field.name)))
      case _: org.apache.spark.sql.types.StructType =>
        acc.withColumn(field.name, when(col(field.name).isNull, lit(null)).otherwise(col(field.name)))
      case _ => acc
    }
  }
}

// Read JSON file into a DataFrame
val filePath = "dbfs:/mnt/dvu/Data/emblemepispdi/pharmacy-eh-monthly/1730224941140/1/5.0/emblemepispdi_cdm_pharmacy_Json.json"
val df = spark.read.json(filePath)

// Apply the function to remove empty arrays and objects
val cleanedDf = removeEmpty(df)

// Write the cleaned DataFrame back to JSON
cleanedDf.write.mode(SaveMode.Overwrite).json("dbfs:/mnt/dvu/Data/sample/provider/00000000/240618/samplepdi_prov_Cleaned_F.json")

display(cleanedDf)

// COMMAND ----------

import org.apache.spark.sql.functions._
import org.apache.spark.sql.{DataFrame, SaveMode}

// Function to remove empty arrays and objects
def removeEmpty(df: DataFrame): DataFrame = {
  df.schema.fields.foldLeft(df) { (acc, field) =>
    field.dataType match {
      case _: org.apache.spark.sql.types.ArrayType =>
        acc.withColumn(field.name, when(size(col(field.name)) === 0, lit(null)).otherwise(col(field.name)))
      case _: org.apache.spark.sql.types.StructType =>
        acc.withColumn(field.name, when(col(field.name).isNull, lit(null)).otherwise(col(field.name)))
      case _ => acc
    }
  }
}

// Read JSON file into a DataFrame
val filePath = "dbfs:/mnt/dvu/Data/emblemepispdi/pharmacy-eh-monthly/1730224941140/1/5.0/emblemepispdi_cdm_pharmacy_Json.json"
val df = spark.read.json(filePath)

// Apply the function to remove empty arrays and objects
val cleanedDf = removeEmpty(df)

// Convert DataFrame to RDD of JSON strings
val jsonRDD = cleanedDf.toJSON.rdd

// Function to remove empty brackets from JSON strings
def removeEmptyBrackets(jsonStr: String): String = {
  jsonStr.replaceAll("\\{\\}", "null").replaceAll("\\[\\]", "null")
}

// Apply the function to remove empty brackets
val cleanedJsonRDD = jsonRDD.map(removeEmptyBrackets)

// Convert RDD back to DataFrame
val cleanedJsonDf = spark.read.json(cleanedJsonRDD)

// Write the cleaned DataFrame back to JSON
cleanedJsonDf.write.mode(SaveMode.Overwrite).json("dbfs:/mnt/dvu/Data/sample/provider/00000000/240618/samplepdi_prov_Cleaned_ABC.json")

display(cleanedJsonDf)

// COMMAND ----------

// MAGIC %python
// MAGIC import json
// MAGIC
// MAGIC def remove_empty_brackets(json_data):
// MAGIC     if isinstance(json_data, dict):
// MAGIC         return {k: remove_empty_brackets(v) for k, v in json_data.items() if v not in ({}, [])}
// MAGIC     elif isinstance(json_data, list):
// MAGIC         return [remove_empty_brackets(v) for v in json_data if v not in ({}, [])]
// MAGIC     else:
// MAGIC         return json_data
// MAGIC
// MAGIC # Read JSON file from DBFS
// MAGIC file_path = "dbfs:/mnt/dvu/Data/emblemepispdi/pharmacy-eh-monthly/1730224941140/1/5.0/emblemepispdi_cdm_pharmacy_Json.json"
// MAGIC json_str = dbutils.fs.head(file_path)
// MAGIC json_data = json.loads(json_str)
// MAGIC
// MAGIC # Remove empty brackets
// MAGIC cleaned_data = remove_empty_brackets(json_data)
// MAGIC
// MAGIC
// MAGIC #cleanedJson.write.mode(SaveMode.Overwrite).json("dbfs:/mnt/dvu/Data/sample/provider/00000000/240618/samplepdi_prov_Cleaned_AB.json")
// MAGIC # Write cleaned JSON back to DBFS
// MAGIC dbutils.fs.put("dbfs:/mnt/dvu/Data/sample/provider/00000000/240618/samplepdi_prov_Cleaned_ABC.json", json.dumps(cleaned_data, indent=2), overwrite=True)

// COMMAND ----------

// MAGIC %python
// MAGIC from pyspark.sql import SparkSession
// MAGIC
// MAGIC # Initialize Spark session
// MAGIC spark = SparkSession.builder.appName("Read JSON").getOrCreate()
// MAGIC
// MAGIC # Read JSON file into a DataFrame
// MAGIC file_path = "dbfs:/mnt/dvu/Data/emblemepispdi/pharmacy-eh-monthly/1730224941140/1/5.0/emblemepispdi_cdm_pharmacy_Json.json"
// MAGIC df = spark.read.json(file_path)
// MAGIC
// MAGIC # Collect DataFrame rows as dictionaries
// MAGIC data = df.collect()
// MAGIC
// MAGIC # Convert rows to JSON strings
// MAGIC import json
// MAGIC json_str = [json.dumps(row.asDict(), indent=2) for row in data]
// MAGIC
// MAGIC # Your existing logic to remove empty brackets
// MAGIC def remove_empty_brackets(json_data):
// MAGIC     if isinstance(json_data, dict):
// MAGIC         return {k: remove_empty_brackets(v) for k, v in json_data.items() if v not in ({}, [])}
// MAGIC     elif isinstance(json_data, list):
// MAGIC         return [remove_empty_brackets(v) for v in json_data if v not in ({}, [])]
// MAGIC     else:
// MAGIC         return json_data
// MAGIC
// MAGIC # Assuming you want to process each JSON object separately
// MAGIC json_data = [json.loads(j) for j in json_str]
// MAGIC cleaned_data = [remove_empty_brackets(j) for j in json_data]
// MAGIC
// MAGIC # Write cleaned JSON back to DBFS
// MAGIC # Note: This will write each JSON object as a separate line in the file
// MAGIC cleaned_json_str = "\n".join([json.dumps(j, indent=2) for j in cleaned_data])
// MAGIC dbutils.fs.put("dbfs:/mnt/dvu/Data/sample/provider/00000000/240618/samplepdi_prov_Cleaned_ABC.json", cleaned_json_str, overwrite=True)

// COMMAND ----------

// MAGIC %python
// MAGIC import json
// MAGIC
// MAGIC def remove_empty_brackets(json_data):
// MAGIC     if isinstance(json_data, dict):
// MAGIC         for key, value in json_data.items():
// MAGIC             if isinstance(value, (dict, list)):
// MAGIC                 json_data[key] = remove_empty_brackets(value)
// MAGIC                 if json_data[key] == {} or json_data[key] == []:
// MAGIC                     del json_data[key]
// MAGIC     elif isinstance(json_data, list):
// MAGIC         for i in range(len(json_data) - 1, -1, -1):
// MAGIC             if isinstance(json_data[i], (dict, list)):
// MAGIC                 json_data[i] = remove_empty_brackets(json_data[i])
// MAGIC                 if json_data[i] == {} or json_data[i] == []:
// MAGIC                     del json_data[i]
// MAGIC     return json_data
// MAGIC
// MAGIC # Read JSON file from DBFS
// MAGIC file_path = "dbfs:/path/to/your/json/file.json"
// MAGIC json_str = dbutils.fs.head(file_path)
// MAGIC json_data = json.loads(json_str)
// MAGIC
// MAGIC # Remove empty brackets
// MAGIC cleaned_data = remove_empty_brackets(json_data)
// MAGIC
// MAGIC # Write cleaned JSON back to DBFS
// MAGIC dbutils.fs.put(file_path, json.dumps(cleaned_data, indent=2))

// COMMAND ----------

const isEmptyObject = x => Object.keys(x).length === 0;
const not = x => ! x;
const comp = f => g => x => f (g (x));
const remove = f => xs => xs.filter (comp (not) (f));

// your input json
let json = '{"test": [{},{},{"x": 1}], "test2": [{},{}], "a": 1, "b": 2}';

// parsed json
let data = JSON.parse(json);

// transform data
let output = JSON.stringify(Object.assign({}, data, {

  // remove all empty objects from `test`
  test: remove (isEmptyObject) (data.test),

  // remove all empty objects from `test2`
  test2: remove (isEmptyObject) (data.test2),
}));

// display output
console.log(output); // '{"test":[{"x":1}],"test2":[],"a":1,"b":2}'

// COMMAND ----------


// Convert DataFrame to RDD of strings
val rdd = json.toJSON.rdd

// Replace all instances of {}, and {} with blanks and remove these blank arrays and objects
val cleanedRdd = rdd.map(_.replace("{},", "").replace("{}", "").trim).filter(_.nonEmpty)

// Convert RDD back to DataFrame
val cleanedDf = spark.read.json(cleanedRdd)

// Save the cleaned DataFrame back to JSON
cleanedDf.write.mode(SaveMode.Overwrite).json("dbfs:/mnt/dvu/Data/sample/provider/00000000/240618/samplepdi_prov_Cleaned.json")

// COMMAND ----------

import org.apache.spark.sql.functions._
import org.apache.spark.sql.{DataFrame, SaveMode}

// Function to remove empty arrays and objects
def removeEmpty(df: DataFrame): DataFrame = {
  df.schema.fields.foldLeft(df) { (acc, field) =>
    field.dataType match {
      case _: org.apache.spark.sql.types.ArrayType =>
        acc.withColumn(field.name, when(size(col(field.name)) === 0, lit(null)).otherwise(col(field.name)))
      case _: org.apache.spark.sql.types.StructType =>
        acc.withColumn(field.name, when(col(field.name).isNull, lit(null)).otherwise(col(field.name)))
      case _ => acc
    }
  }
}

// Read JSON file into a DataFrame
val filePath = "dbfs:/mnt/dvu/Data/emblemepispdi/pharmacy-eh-monthly/1730224941140/1/5.0/emblemepispdi_cdm_pharmacy_Json.json"
val df = spark.read.json(filePath)

// Apply the function to remove empty arrays and objects
val cleanedDf = removeEmpty(df)

// Convert DataFrame to RDD of JSON strings
val jsonRDD = cleanedDf.toJSON.rdd

// Function to remove empty brackets from JSON strings
def removeEmptyBrackets(jsonStr: String): String = {
  jsonStr.replaceAll("\\{\\}", "null").replaceAll("\\[\\]", "null")
}

// Apply the function to remove empty brackets
val cleanedJsonRDD = jsonRDD.map(removeEmptyBrackets)

// Convert RDD back to DataFrame
val cleanedJsonDf = spark.read.json(cleanedJsonRDD)

// Write the cleaned DataFrame back to JSON
cleanedJsonDf.write.mode(SaveMode.Overwrite).json("dbfs:/mnt/dvu/Data/sample/provider/00000000/240618/samplepdi_prov_Cleaned_FG.json")

display(cleanedJsonDf)

// COMMAND ----------


val text = spark.read.text("dbfs:/mnt/dvu/Data/emblemepispdi/pharmacy-eh-monthly/1730224941140/1/5.0/emblemepispdi_cdm_pharmacy_Json.json")
  .withColumn("value",expr("REPLACE(value,'{},','')"))
  .withColumn("value",expr("REPLACE(value,'{}','')"))

display(text)
//text.write.mode(SaveMode.Overwrite).text("dbfs:/mnt/dvu/Data/sample/provider/00000000/240618/samplepdi_prov_Cleaned_FGHI.json")

// COMMAND ----------


val Transformations = s"""
{"dataObjects":[
  {"alias":"🧪","functionName":"dataTransformation","functionParameters":{"columnArray":"value","queryExpression":"REPLACE('{},','')"}},
    {"alias":"🧪","functionName":"dataTransformation","functionParameters":{"columnArray":"value","queryExpression":"REPLACE('{}','')"}},
{
    "alias": "Repartitioning",
    "functionName": "repartitionData",
    "functionParameters": {
        "numPartitions": "200",
    }

]}"""

val Native = com.optum.ivm.components.DataTransformer.DataTransformer.performTransformations(spark, text, com.optum.ivm.components.DataTransformer.DataTransformer.parseDataObject(Transformations))

display(Native)