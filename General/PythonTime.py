# Databricks notebook source
jsonStr = """
{
"diagnosis": {
            "title": "Diagnosis",
            "description": "",
            "type": "array",
            "items": {
              "type": "object",
              "properties": {
                "diagnosisCodeIdentifier": {
                  "title": "Diagnosis Code  Identifier",
                  "description": "This field contains the diagnosis code assigned to this diagnosis.",
                  "type": "string"
                },
                "diagnosisCodeText": {
                  "title": "Diagnosis Code  Text",
                  "description": "This field contains the description to this diagnosis.",
                  "type": "string"
                },
                "diagnosisCodeNameOfCodingSystem": {
                  "title": "Diagnosis Code  Name of Coding System",
                  "description": "This field describes the coding scheme of this diagnosis.",
                  "type": "string"
                },
                "diagnosisDiagnosisDate/Time": {
                  "title": "Diagnosis  Diagnosis Date/Time",
                  "description": "This field contains the date/time that the diagnosis was determined.",
                  "type": "string"
                },
                "diagnosisDiagnosisType": {
                  "title": "Diagnosis  Diagnosis Type",
                  "description": "This field contains a code that identifies the type of diagnosis being sent.",
                  "type": "string"
                }
              }
            }
          }
}
"""

# COMMAND ----------

import json

data = json.loads(jsonStr)
fieldName = list(data.keys())[0]
print("//" + fieldName)
print("   ")
str = f'dfPri = dfPri.withColumn("{fieldName}", struct('
for entry in data[fieldName]["properties"]:
    entryType = ""
    try:

        if (data[fieldName]["properties"][entry]["type"] == "number"):
            entryType += "int"
        else:
            entryType += data[fieldName]["properties"][entry]["type"]

    except:
        entryType += "string"

    if (entryType == "string") or (entryType == "int"):
        str +=  f'if (dfPri.columns.map(_.toLowerCase).contains("{entry}".toLowerCase)) col("{entry}").cast("{entryType}").as("{entry}") else lit("null").as("{entry}"),'
    else: 
        str += f' col("{entry}"),'
print(str + "))")

### check for lengths statements
# print("   ")
# print(" ***check for lengths statements***  ")
# print("   ")
# print("#" + fieldName)
# print("   ")
# str = "if(CDMUtils[String].validateArrayLengths(List("
# for entry in data[fieldName]["items"]["properties"]:
#     str += entry + "s, "
# print(str + ")))")

# COMMAND ----------

import json

data = json.loads(jsonStr)
fieldName = list(data.keys())[0]
print("//" + fieldName)
print("   ")
str = f'dfPri = dfPri.withColumn("{fieldName}", struct('
for entry in data[fieldName]["items"]:
    entryType = ""
    try:

        if (data[fieldName]["items"][entry]["type"] == "number"):
            entryType += "int"
        else:
            entryType += data[fieldName]["items"][entry]["type"]
            
    except:
        entryType += "string"

    if (entryType == "string") or (entryType == "int"):
        str +=  f'if (dfPri.columns.map(_.toLowerCase).contains("{entry}".toLowerCase)) col("{entry}").cast("{entryType}").as("{entry}") else lit("null").as("{entry}"),'
    else: 
        str += f' col("{entry}"),'
print(str + "))")

# COMMAND ----------

import sys

sys.version

# COMMAND ----------

import json

data = json.loads(jsonStr)
fieldName = list(data.keys())[0]
print("//" + fieldName)
print("   ")
for entry in data[fieldName]["items"]["properties"]:
    print(
        f'val {entry}s = priDf.columns.filter(c => c.toLowerCase.contains("{entry}".toLowerCase)).map(c => c.toLowerCase).sorted'
    )

### check for lengths statements
print("   ")
print(" ***check for lengths statements***  ")
print("   ")
print("#" + fieldName)
print("   ")
str = "if(CDMUtils[String].validateArrayLengths(List("
for entry in data[fieldName]["items"]["properties"]:
    str += entry + "s, "
print(str + ")))")

### withColumn statements
print("   ")
print(" ***withColumn statements***  ")
print("   ")
print("#" + fieldName)
print("   ")
for entry in data[fieldName]["items"]["properties"]:
    print("    " + f'.withColumn("{entry}", array({entry}s.head, {entry}s.tail :_*))')

print("   ")
print("   ")
print("#" + fieldName)
print("   ")
zipStr = ".withColumn(" + '"' + fieldName + '"' + "," + " arrays_zip("
for entry in data[fieldName]["items"]["properties"]:
    zipStr += "$" + '"' + entry + '"' + ", "

### drop command
print("   ")
print(" ***drop command***  ")
print("   ")
print("   ")
dropStr = ".drop("
for entry in data[fieldName]["items"]["properties"]:
    dropStr += '"' + entry + '"' + ", "

print(zipStr + "))" + dropStr + ")")

### sql command
print("   ")
print(" ***sql command***  ")
print("   ")
print("   ")
sqlStr = (
    "dfadt = dfadt.withColumn(" + '"' + fieldName + '"' + "," + ' expr("array(struct('
)
for entry in data[fieldName]["items"]["properties"]:
    sqlStr += "NULL AS " + entry + ", "
cmd = sqlStr + '))"))'
print(cmd.rstrip(","))
print(cmd.rindex(","))

# COMMAND ----------

