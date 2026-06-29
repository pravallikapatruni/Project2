# Databricks notebook source
dbutils.widgets.removeAll()

# COMMAND ----------

import time
start_time = time.time()

# COMMAND ----------

import os
from pyspark.sql.functions import col, explode

envName = os.getenv("envName", "")
catalogDB = {
    "test2": "qa_oipdi",
    "stage": "stage_oipdi",
    "prod": "prod_oipdi"
}.get(envName, "")

dbutils.widgets.text("customer", "", "") #thppdi
dbutils.widgets.text("correlationId", "", "") #1000000000300
dbutils.widgets.text("runId", "1", "") #1
dbutils.widgets.text("pipelineName", "", "") #member-weekly
dbutils.widgets.text("batchStartTime", "","") #20260107082900
dbutils.widgets.text("pipelineConfiguration", "", "") #/dbfs/mnt/dvu/Configs/thppdi/member-weekly/Config_Mem_Thppdi.json
dbutils.widgets.text("isState", "", "") #true/false
dbutils.widgets.text("currentDate", "N/A", "") #2025-08-11
dbutils.widgets.text("stateCode", "N/A", "") #AZ
dbutils.widgets.text("domain", "member", "") #member
dbutils.widgets.text("fileDataType", "IPROELIG", "") #IMPC/DEM/ADDR/PCP/IPROELIG

customer = dbutils.widgets.get("customer")
correlationId = dbutils.widgets.get("correlationId")
runId = dbutils.widgets.get("runId")
pipelineName = dbutils.widgets.get("pipelineName")
batchStartTime = dbutils.widgets.get("batchStartTime")
pipelineConfiguration = dbutils.widgets.get("pipelineConfiguration")
isState = dbutils.widgets.get("isState")
currentDate = dbutils.widgets.get("currentDate")
stateCode = dbutils.widgets.get("stateCode")
cName = customer.replace('-', '_')
domain = dbutils.widgets.get("domain")
fileDataType = dbutils.widgets.get("fileDataType")

updatedPath=f"abfss://dvu@dlsoipdimain{envName}.dfs.core.windows.net"
pipelineConfigurationUpdated = pipelineConfiguration.replace('/dbfs/mnt/dvu',updatedPath)

df = spark.read.format("json").option("multiline","true").load(pipelineConfigurationUpdated)
# df.printSchema() 

df_new = df.select(explode(col("pipelineNodes")).alias("node")).filter(col("node").getItem("nodeName") == f"RAW_DATA_QC_{fileDataType}")
# df_new.printSchema()

inputFilePath = df_new.select(col("node.json.inputFilePath")).distinct().collect()[0][0]
inputFileLocation = df_new.select(col("node.json.inputFileLocation")).distinct().collect()[0][0]
arrayList = df_new.select(col("node.json.arrayList")).distinct().collect()[0][0]
mappingPath = df_new.select(col("node.json.mappingPath")).distinct().collect()[0][0]
sep = df_new.select(col("node.json.sep")).distinct().collect()[0][0]
header = df_new.select(col("node.json.header")).distinct().collect()[0][0]
trailer = df_new.select(col("node.json.trailer")).distinct().collect()[0][0]
filterColName = df_new.select(col("node.json.filterColName")).distinct().collect()[0][0]
filterData = df_new.select(col("node.json.filterData")).distinct().collect()[0][0]
fileType = df_new.select(col("node.json.fileType")).distinct().collect()[0][0]
schemaDB = df_new.select(col("node.json.schemaDB")).distinct().collect()[0][0]
QCInputTemplatePath = df_new.select(col("node.json.QCInputTemplatePath")).distinct().collect()[0][0]

if isState == "true":
    current_date = currentDate
else:
    current_date = "N/A"

if isState == "true":
    state_code = stateCode
else:
    state_code = "N/A"

filemapping = mappingPath.format(envName=envName)
QCInputTemplate = QCInputTemplatePath.format(envName=envName)

configFile = inputFilePath.format(envName=envName, customer=customer, pipelineName=pipelineName, correlationId=correlationId, arrayList=arrayList)

# display(inputFilePath)
# display(inputFileLocation)
print(arrayList)

# COMMAND ----------

import ast
from pyspark.sql.functions import col

def formatSize(sizeInBytes: int) -> str:
    sizeInGB = sizeInBytes / (1024 * 1024 * 1024)
    return f"{sizeInGB:.8f} GB"

checkA = arrayList
checkA_list = ast.literal_eval(checkA)

df_map = {}
output = []
combined_df = None

for variable_name in checkA_list:
    df_name = f"{correlationId}_{cName}_{variable_name}"
    file_path = inputFileLocation.format(
        envName=envName,
        customer=customer,
        current_date=current_date,
        stateCode=state_code,
        correlationId=correlationId,
        variable_name=variable_name,
        pipelineName=pipelineName,
    )
    files_list = inputFilePath.format(
        envName=envName,
        customer=customer,
        current_date=current_date,
        stateCode=state_code,
        correlationId=correlationId,
        pipelineName=pipelineName,
    )
    files = dbutils.fs.ls(files_list)
    for f in files:
        output.append(
            {
                "variable_name": variable_name,
                "path": f.path,
                "name": f.name,
                "size": f.size,
            }
        )

    dfInfo = spark.createDataFrame(output)
    filtered_dfInfo = dfInfo.filter(col("name").contains(variable_name))

    variableName = variable_name

    LOAD_FILE_NAME = filtered_dfInfo.select(col("name")).collect()[0]["name"]
    FSIZE_GB = filtered_dfInfo.select(col("size")).collect()[0]["size"]
    FILE_SIZE_GB = formatSize(FSIZE_GB)
    CORRELATION_ID = f"{correlationId}"
    RUN_ID = f"{runId}"
    LOAD_DATE_TIME = spark.sql(
        "select CAST(REPLACE(CAST(date_format(from_utc_timestamp(current_timestamp(), 'America/Chicago'),'yyyy-MM-dd HH:mm:ss') as STRING),'T','' '') AS TIMESTAMP)"
    ).collect()[0][0]

    INCOMING_FILE_SIZE = spark.createDataFrame(
        [
            (
                CORRELATION_ID,
                RUN_ID,
                LOAD_FILE_NAME,
                LOAD_DATE_TIME,
                FILE_SIZE_GB,
                variableName,
            )
        ],
        [
            "CORRELATION_ID",
            "RUN_ID",
            "LOAD_FILE_NAME",
            "LOAD_DATE_TIME",
            "FILE_SIZE_GB",
            "VARIABLE_NAME",
        ],
    )

    if combined_df is not None:
        combined_df = combined_df.union(INCOMING_FILE_SIZE)
    else:
        combined_df = INCOMING_FILE_SIZE

    mapping_df = spark.read.format("csv").option("header", "true").load(filemapping)
    mapping_dict = {
        row["CLIENT FIELD NAME"]: row["OPTUM DED FIELD NAME"]
        for row in mapping_df.select("CLIENT FIELD NAME", "OPTUM DED FIELD NAME").collect()
        if row["CLIENT FIELD NAME"] and row["OPTUM DED FIELD NAME"]
    }

    df = (
        spark.read.format(fileType)
        .option("header", header)
        .option("sep", sep)
        .load(file_path)
    )
    if trailer == 'true':
        df = df.filter(~col(filterColName).contains(filterData) | col(filterColName).isNull())
    display(df.count())

    for client_field, optum_field in mapping_dict.items():
        if client_field in df.columns:
            df = df.withColumnRenamed(client_field, optum_field)

    df_map[df_name] = df
    df_map[df_name].createOrReplaceGlobalTempView(df_name)

if combined_df is not None:
    combined_df.createOrReplaceGlobalTempView(f"combined_input_{correlationId}_{fileDataType}_fs")

# COMMAND ----------

from pyspark.sql.functions import col, sum as spark_sum, when

def calculate_populated_stats(df):
    total_count = df.count()
    exprs = []
    for c in df.columns:
        populated_expr = spark_sum(when((col(c).isNotNull()) & (col(c) != ""), 1).otherwise(0)).alias(f"{c}_populated")
        not_populated_expr = spark_sum(when((col(c).isNull()) | (col(c) == ""), 1).otherwise(0)).alias(f"{c}_not_populated")
        exprs.extend([populated_expr, not_populated_expr])
    stats_row = df.agg(*exprs).collect()[0].asDict()
    result = []
    for c in df.columns:
        populated = stats_row[f"{c}_populated"]
        not_populated = stats_row[f"{c}_not_populated"]
        percentage = round((populated / total_count * 100), 2) if total_count > 0 else 0
        result.append({
            "FIELDNAME": c,
            "TOTALRECORDCOUNT": total_count,
            "POPULATEDRECORDCOUNT": populated,
            "NONPOPULATEDRECORDCOUNT": not_populated,
            "PERCENTAGE_POPULATED": percentage
        })
    return spark.createDataFrame(result)

result_cnt = calculate_populated_stats(df_map[df_name])
result_cnt.createOrReplaceTempView(f"result_cnt_{correlationId}_{fileDataType}")
display(result_cnt)

# COMMAND ----------

dfQCInputTemplate = spark.read.format("csv").option("header", "true").option("sep", "|").load(QCInputTemplate)
dfQCInputTemplate.createOrReplaceTempView(f"qc_config_{correlationId}")
QCInputTemplate_df = spark.sql(f"SELECT Field_Name,Treshold_nullVal FROM qc_config_{correlationId} where Nullable='N' ")
QCInputAV_df = spark.sql(f"SELECT Field_Name, AllowedValues,Treshold_allwVal FROM qc_config_{correlationId} where AllowedValues is not null ")
QCInputSPC_df = spark.sql(f"SELECT Field_Name,Treshold_splChr FROM qc_config_{correlationId} where SpecialCharacters = 'N' ")
QCInputNM_df = spark.sql(f"SELECT Field_Name,Data_Type,Treshold_dataTyp FROM qc_config_{correlationId} where Data_Type like '%numeric%' ")
QCInputDC_df = spark.sql(f"SELECT Field_Name,Data_Type,Treshold_dataTyp FROM qc_config_{correlationId} where Data_Type like '%decimal%' ")
QCInputFM_df = spark.sql(f"SELECT Field_Name,Field_Format,Treshold_fldFrmt FROM qc_config_{correlationId} where Field_Format is not null ")
QCInputminQ_df = spark.sql(f"SELECT Field_Name, Min_Length,Treshold_minLen FROM qc_config_{correlationId} where Min_Length is not null ")
QCInputmaxQ_df = spark.sql(f"SELECT Field_Name, Max_Length,Treshold_maxLen FROM qc_config_{correlationId} where Max_Length is not null ")
QCInputTemplateFO_df = spark.sql(f"SELECT cast(Field_Order as int) as Field_Order,Field_Name as FieldName FROM qc_config_{correlationId} ")
QCInputTemplateFO_df.createOrReplaceTempView(f"QCInputTemplateFO_df_{correlationId}_{fileDataType}")

# COMMAND ----------

from pyspark.sql.functions import length, max as spark_max, col

def get_max_length(df, qc_max_df=None):
    cols = df.columns
    max_vals = df.agg(*[spark_max(col(c)).alias(c) for c in cols]).collect()[0].asDict()
    max_len_vals = df.agg(*[spark_max(length(col(c))).alias(c) for c in cols]).collect()[0].asDict()
    total_count = df.count()

    max_thresholds = {}
    treshold_maxLen_map = {}
    if qc_max_df is not None:
        for row in qc_max_df.collect():
            max_thresholds[row['Field_Name']] = row['Max_Length']
            treshold_maxLen_map[row['Field_Name']] = (
                float(row['Treshold_maxLen'])
                if 'Treshold_maxLen' in row and row['Treshold_maxLen'] not in (None, '', 'null')
                else None
            )

    maxvalue_errorcount_dict = {}
    for c in cols:
        max_val = max_thresholds.get(c)
        if max_val is not None:
            maxvalue_errorcount_dict[c] = df.filter(
                (col(c).isNotNull()) &
                (col(c) != "") &
                (length(col(c)) > int(max_val))
            ).count()
        else:
            maxvalue_errorcount_dict[c] = 0

    result = []
    for c in cols:
        max_err_count = maxvalue_errorcount_dict[c]
        max_err_pct = round((max_err_count / total_count) * 100, 2) if total_count > 0 else None
        treshold_maxLen = treshold_maxLen_map.get(c)
        if treshold_maxLen is not None and max_err_pct is not None and max_err_pct >= treshold_maxLen:
            maxLen_Flag = "ERROR"
        else:
            maxLen_Flag = None
        result.append({
            "FIELDNAME": str(c) if c is not None else None,
            "MAXVALUE": str(max_vals[c]) if max_vals[c] is not None else None,
            "MAX_LENGTH": str(max_len_vals[c]) if max_len_vals[c] is not None else None,
            "TOTALRECORDCOUNT": int(total_count) if total_count is not None else None,
            "MAXLEN_ERRORCOUNT": int(max_err_count) if max_err_count is not None else None,
            "MAXLEN_ERRORPCT": float(max_err_pct) if max_err_pct is not None else None,
            "maxLen_Flag": str(maxLen_Flag) if maxLen_Flag is not None else None
        })

    from pyspark.sql.types import StructType, StructField, StringType, IntegerType, FloatType
    schema = StructType([
        StructField('FIELDNAME', StringType(), True),
        StructField('MAXVALUE', StringType(), True),
        StructField('MAX_LENGTH', StringType(), True),
        StructField('TOTALRECORDCOUNT', IntegerType(), True),
        StructField('MAXLEN_ERRORCOUNT', IntegerType(), True),
        StructField('MAXLEN_ERRORPCT', FloatType(), True),
        StructField('maxLen_Flag', StringType(), True)
    ])
    return spark.createDataFrame(result, schema)

max_det = get_max_length(df_map[df_name], QCInputmaxQ_df)
max_det.createOrReplaceTempView(f"max_det_{correlationId}_{fileDataType}")
display(max_det)

# COMMAND ----------

from pyspark.sql.functions import length, min as spark_min, col

def get_min_length(df, qc_min_df=None):
    cols = df.columns
    min_vals = df.agg(*[spark_min(col(c)).alias(c) for c in cols]).collect()[0].asDict()
    min_len_vals = df.agg(*[spark_min(length(col(c))).alias(c) for c in cols]).collect()[0].asDict()
    total_count = df.count()

    min_thresholds = {}
    treshold_minLen_map = {}
    if qc_min_df is not None:
        for row in qc_min_df.collect():
            min_thresholds[row['Field_Name']] = row['Min_Length']
            treshold_minLen_map[row['Field_Name']] = (
                float(row['Treshold_minLen'])
                if 'Treshold_minLen' in row and row['Treshold_minLen'] not in (None, '', 'null')
                else None
            )

    minvalue_errorcount_dict = {}
    for c in cols:
        min_val = min_thresholds.get(c)
        if min_val is not None:
            minvalue_errorcount_dict[c] = df.filter(
                (col(c).isNotNull()) &
                (col(c) != "") &
                (length(col(c)) < int(min_val))
            ).count()
        else:
            minvalue_errorcount_dict[c] = 0

    result = []
    for c in cols:
        min_err_count = minvalue_errorcount_dict[c]
        min_err_pct = round((min_err_count / total_count) * 100, 2) if total_count > 0 else None
        treshold_minLen = treshold_minLen_map.get(c)
        if treshold_minLen is not None and min_err_pct is not None and min_err_pct >= treshold_minLen:
            minLen_Flag = "ERROR"
        else:
            minLen_Flag = None
        result.append({
            "FIELDNAME": str(c) if c is not None else None,
            "MINVALUE": str(min_vals[c]) if min_vals[c] is not None else None,
            "MIN_LENGTH": str(min_len_vals[c]) if min_len_vals[c] is not None else None,
            "TOTALRECORDCOUNT": int(total_count) if total_count is not None else None,
            "MINLEN_ERRORCOUNT": int(min_err_count) if min_err_count is not None else None,
            "MINLEN_ERRORPCT": float(min_err_pct) if min_err_pct is not None else None,
            "minLen_Flag": str(minLen_Flag) if minLen_Flag is not None else None
        })

    from pyspark.sql.types import StructType, StructField, StringType, IntegerType, FloatType
    schema = StructType([
        StructField('FIELDNAME', StringType(), True),
        StructField('MINVALUE', StringType(), True),
        StructField('MIN_LENGTH', StringType(), True),
        StructField('TOTALRECORDCOUNT', IntegerType(), True),
        StructField('MINLEN_ERRORCOUNT', IntegerType(), True),
        StructField('MINLEN_ERRORPCT', FloatType(), True),
        StructField('minLen_Flag', StringType(), True)
    ])
    return spark.createDataFrame(result, schema)

min_det = get_min_length(df_map[df_name], QCInputminQ_df)
min_det.createOrReplaceTempView(f"min_det_{correlationId}_{fileDataType}")
display(min_det)

# COMMAND ----------

min_det_df = spark.sql(f"SELECT * FROM min_det_{correlationId}_{fileDataType}")
max_det_df = spark.sql(f"SELECT * FROM max_det_{correlationId}_{fileDataType}")

from pyspark.sql.functions import coalesce

combined_minmax_df = min_det_df.alias("min").join(
    max_det_df.alias("max"),
    on="FIELDNAME",
    how="full_outer"
).select(
    coalesce(col("min.FIELDNAME"), col("max.FIELDNAME")).alias("FIELDNAME"),
    col("MINVALUE"),
    col("MAXVALUE"),
    col("MIN_LENGTH"),
    col("MAX_LENGTH"),
    coalesce(col("min.TOTALRECORDCOUNT"), col("max.TOTALRECORDCOUNT")).alias("TOTAL_RECORDCOUNT"),
    col("MINLEN_ERRORCOUNT"),
    col("MINLEN_ERRORPCT"),
    col("minLen_Flag"),
    col("MAXLEN_ERRORCOUNT"),
    col("MAXLEN_ERRORPCT"),
    col("maxLen_Flag")
)

combined_minmax_df.createOrReplaceTempView(f"minmax_det_{correlationId}_{fileDataType}")
display(combined_minmax_df)

# COMMAND ----------

from pyspark.sql.functions import col, trim, regexp_replace, when, sum as spark_sum, lit, to_date

def check_format_fields(df, qc_fm_df):
    tcount = df.count()
    fields_info = [
        (row['Field_Name'], row['Field_Format'], row['Treshold_fldFrmt']) for row in qc_fm_df.collect()
    ]
    format_fields = set([field for field, _, _ in fields_info])
    format_map = {field: fmt for field, fmt, _ in fields_info}
    treshold_map = {field: float(thresh) if thresh not in (None, '', 'null') else None for field, _, thresh in fields_info}
    all_columns = df.columns

    format_regex_map = {
        "yyyy-MM-dd": r"^\d{4}-\d{2}-\d{2}$",
        "MM/dd/yyyy": r"^\d{2}/\d{2}/\d{4}$",
        "yyyyMMdd": r"^\d{8}$",
        "dd-MM-yyyy": r"^\d{2}-\d{2}-\d{4}$",
        "yyyy-MM-dd HH:mm:ss.SSS": r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\.\d{3}$",
    }

    spark_date_format_map = {
        "yyyy-MM-dd": "yyyy-MM-dd",
        "MM/dd/yyyy": "MM/dd/yyyy",
        "yyyyMMdd": "yyyyMMdd",
        "dd-MM-yyyy": "dd-MM-yyyy",
        "yyyy-MM-dd HH:mm:ss.SSS": "yyyy-MM-dd HH:mm:ss.SSS",
    }

    exprs = []
    for field in all_columns:
        if field in format_fields:
            fmt = format_map[field]
            regex = format_regex_map.get(fmt, fmt)
            spark_fmt = spark_date_format_map.get(fmt, None)
            if spark_fmt:
                expr = spark_sum(
                    when(
                        (col(field).isNotNull()) & (col(field) != "") & (
                            ~trim(col(field).cast("string")).rlike(regex) | 
                            to_date(trim(col(field).cast("string")), spark_fmt).isNull()
                        ), 1
                    ).otherwise(0)
                ).alias(field)
            else:
                expr = spark_sum(
                    when(
                        (col(field).isNotNull()) & (col(field) != "") &
                        ~trim(col(field).cast("string")).rlike(regex), 1
                    ).otherwise(0)
                ).alias(field)
        else:
            expr = lit(0).alias(field)
        exprs.append(expr)

    counts_row = df.agg(*exprs).collect()[0].asDict()
    treshold_check1 = {field: (round((counts_row[field] / tcount) * 100, 2) if tcount > 0 else None) for field in counts_row}
    result = []
    for field in all_columns:
        isformatcount = counts_row[field]
        treshold_val = treshold_map.get(field)
        treshold_ratio = treshold_check1.get(field)
        if field in format_fields and treshold_val is not None and treshold_ratio is not None:
            isformcount_flag = "ERROR" if treshold_ratio >= treshold_val else None
        else:
            isformcount_flag = None
        result.append({
            "FIELDNAME": field,
            "isformatcount": isformatcount,
            "isformcount_flag": isformcount_flag
        })

    from pyspark.sql.types import StructType, StructField, StringType, IntegerType
    schema = StructType([
        StructField('FIELDNAME', StringType(), True),
        StructField('isformatcount', IntegerType(), True),
        StructField('isformcount_flag', StringType(), True)
    ])
    return spark.createDataFrame(result, schema=schema)

format_error_df = check_format_fields(df_map[df_name], QCInputFM_df)
format_error_df.createOrReplaceTempView(f"format_error_df_{correlationId}_{fileDataType}")
display(format_error_df)

# COMMAND ----------

from pyspark.sql.functions import col, regexp_replace, trim

def check_decimal_fields(df, qc_dc_df):
    dcount = df.count()
    # Extract field names, their precision/scale, and Treshold_dataTyp
    fields_info = [
        (row['Field_Name'], row['Data_Type'], row['Treshold_dataTyp']) for row in qc_dc_df.collect()
    ]
    decimal_fields = set([field for field, _, _ in fields_info])
    dtype_map = {field: dtype for field, dtype, _ in fields_info}
    treshold_map = {field: float(thresh) if thresh not in (None, '', 'null') else None for field, _, thresh in fields_info}
    all_columns = df.columns
    result = []
    import re
    isdecimalcount_dict = {}
    for field in all_columns:
        if field in decimal_fields:
            dtype = dtype_map[field]
            match = re.search(r'decimal\((\d+),\s*(\d+)\)', dtype, re.IGNORECASE)
            if match:
                precision = int(match.group(1))
                scale = int(match.group(2))
                decimal_regex = fr'^-?\d{{1,{precision-scale}}}(\.\d{{1,{scale}}})?$'
                isdecimalcount = df.filter(
                    (col(field).isNotNull()) & (col(field) != "") &
                    ~trim(regexp_replace(col(field).cast("string"), ",", "")).rlike(decimal_regex)
                ).count()
            else:
                isdecimalcount = 0
        else:
            isdecimalcount = 0
        isdecimalcount_dict[field] = isdecimalcount

    treshold_check2 = {field: (round((isdecimalcount_dict[field] / dcount) * 100, 2) if dcount > 0 else None) for field in all_columns}
    for field in all_columns:
        treshold_val = treshold_map.get(field)
        treshold_ratio = treshold_check2.get(field)
        if field in decimal_fields and treshold_val is not None and treshold_ratio is not None:
            isdecimalcount_flag = 'ERROR' if treshold_ratio > treshold_val else None
        else:
            isdecimalcount_flag = None
        result.append({
            "FIELDNAME": field,
            "isdecimalcount": isdecimalcount_dict[field],
            "isdecimalcount_flag": isdecimalcount_flag
        })
    from pyspark.sql.types import StructType, StructField, StringType, IntegerType
    schema = StructType([
        StructField('FIELDNAME', StringType(), True),
        StructField('isdecimalcount', IntegerType(), True),
        StructField('isdecimalcount_flag', StringType(), True)
    ])
    return spark.createDataFrame(result, schema=schema)

decimal_error_df = check_decimal_fields(df_map[df_name], QCInputDC_df)
decimal_error_df.createOrReplaceTempView(f"decimal_error_df_{correlationId}_{fileDataType}")
display(decimal_error_df)

# COMMAND ----------

from pyspark.sql.functions import col, regexp_replace, trim, when, sum as spark_sum, lit

def check_numeric_fields(df, qc_nm_df):
    fields_info = [
        (row['Field_Name'], row['Treshold_dataTyp']) for row in qc_nm_df.collect()
    ]
    numeric_fields = [field for field, _ in fields_info]
    treshold_map = {field: float(thresh) if thresh not in (None, '', 'null') else None for field, thresh in fields_info}
    numeric_fields_set = set(numeric_fields)
    all_fields = df.columns
    ncount = df.count()

    exprs = [
        spark_sum(
            when(
                ~trim(regexp_replace(col(field).cast("string"), ",", "")).rlike(r"^-?\d+(\.\d+)?$") &
                (col(field).isNotNull()) & (col(field) != ""), 1
            ).otherwise(0)
        ).alias(field) if field in numeric_fields_set else lit(0).alias(field)
        for field in all_fields
    ]

    counts_row = df.agg(*exprs).collect()[0].asDict()
    treshold_check3 = {field: (round((counts_row[field] / ncount) * 100, 2) if ncount > 0 else None) for field in counts_row}
    result = [
        {
            "FIELDNAME": field,
            "isNumericCount": counts_row[field],
            "IsNumericFlag": (
                'ERROR' if field in numeric_fields_set and treshold_map.get(field) is not None and treshold_check3.get(field) is not None and treshold_check3[field] > treshold_map[field]
                else False if field in numeric_fields_set and treshold_map.get(field) is not None and treshold_check3.get(field) is not None
                else None
            )
        }
        for field in all_fields
    ]

    from pyspark.sql.types import StructType, StructField, StringType, IntegerType
    schema = StructType([
        StructField('FIELDNAME', StringType(), True),
        StructField('isNumericCount', IntegerType(), True),
        StructField('IsNumericFlag', StringType(), True)
    ])
    return spark.createDataFrame(result, schema=schema)

numeric_error_df = check_numeric_fields(df_map[df_name], QCInputNM_df)
numeric_error_df.createOrReplaceTempView(f"numeric_error_df_{correlationId}_{fileDataType}")
display(numeric_error_df)

# COMMAND ----------

from pyspark.sql.functions import col, when, sum as spark_sum, lit

def check_nullable_error(df, qc_template_df):
    fields_info = [
        (row['Field_Name'], row['Treshold_nullVal']) for row in qc_template_df.collect()
    ]
    nullable_fields = [field for field, _ in fields_info]
    treshold_map = {field: float(thresh) if thresh not in (None, '', 'null') else None for field, thresh in fields_info}
    nullable_fields_set = set(nullable_fields)
    all_fields = df.columns
    ncount = df.count()

    exprs = [
        spark_sum(
            when(
                (col(field).isNull()) | (col(field) == ""), 1
            ).otherwise(0)
        ).alias(field) if field in nullable_fields_set else lit(0).alias(field)
        for field in all_fields
    ]

    counts_row = df.agg(*exprs).collect()[0].asDict()
    treshold_check = {field: (round((counts_row[field] / ncount) * 100, 2) if ncount > 0 else None) for field in counts_row}
    result = [
        {
            "FIELDNAME": field,
            "ISNULLABLE_ERRORFLAG": (
                "ERROR" if field in nullable_fields_set and treshold_map.get(field) is not None and treshold_check.get(field) is not None and treshold_check[field] >= treshold_map[field]
                else None
            )
        }
        for field in all_fields
    ]

    from pyspark.sql.types import StructType, StructField, StringType
    schema = StructType([
        StructField('FIELDNAME', StringType(), True),
        StructField('ISNULLABLE_ERRORFLAG', StringType(), True)
    ])
    return spark.createDataFrame(result, schema=schema)

nullable_error_df = check_nullable_error(df_map[df_name], QCInputTemplate_df)
nullable_error_df.createOrReplaceTempView(f"nullable_error_df_{correlationId}_{fileDataType}")
display(nullable_error_df)

# COMMAND ----------

from pyspark.sql.functions import col, when, sum as spark_sum, lit
import ast

def check_allowed_values_error(df, qc_av_df):
    total_count = df.count()
    fields_info = [
        (row['Field_Name'], row['AllowedValues'], row['Treshold_allwVal']) for row in qc_av_df.collect()
    ]
    allowed_fields = set([field for field, _, _ in fields_info])
    allowed_values_map = {}
    treshold_map = {field: float(thresh) if thresh not in (None, '', 'null') else None for field, _, thresh in fields_info}
    for field, allowed_values_str, _ in fields_info:
        if allowed_values_str is not None and allowed_values_str.strip().startswith('[') and allowed_values_str.strip().endswith(']'):
            allowed_values = ast.literal_eval(allowed_values_str)
        else:
            allowed_values = [v.strip() for v in allowed_values_str.split(',')] if allowed_values_str else []
        allowed_values_map[field] = allowed_values

    all_columns = df.columns
    exprs = []
    for field in all_columns:
        if field in allowed_fields:
            expr = spark_sum(
                when(
                    (col(field).isNotNull()) & (col(field) != "") & (~col(field).isin(allowed_values_map[field])), 1
                ).otherwise(0)
            ).alias(field)
        else:
            expr = lit(0).alias(field)
        exprs.append(expr)

    counts_row = df.agg(*exprs).collect()[0].asDict()
    treshold_check = {field: (round((counts_row[field] / total_count) * 100, 2) if total_count > 0 else None) for field in counts_row}
    result = []
    for field in all_columns:
        not_allowed_count = counts_row[field]
        treshold_val = treshold_map.get(field)
        treshold_ratio = treshold_check.get(field)
        if field in allowed_fields and treshold_val is not None and treshold_ratio is not None:
            isAllowedValues = "ERROR" if treshold_ratio >= treshold_val else None
        else:
            isAllowedValues = None
        result.append({
            "FIELDNAME": field,
            "AllowedValue_Count": not_allowed_count,
            "isAllowedValues": isAllowedValues
        })
    from pyspark.sql.types import StructType, StructField, StringType, IntegerType
    schema = StructType([
        StructField('FIELDNAME', StringType(), True),
        StructField('AllowedValue_Count', IntegerType(), True),
        StructField('isAllowedValues', StringType(), True)
    ])
    return spark.createDataFrame(result, schema=schema)

allowed_values_error_df = check_allowed_values_error(df_map[df_name], QCInputAV_df)
allowed_values_error_df.createOrReplaceTempView(f"allowed_values_error_df_{correlationId}_{fileDataType}")
display(allowed_values_error_df)

# COMMAND ----------

from pyspark.sql.functions import col, regexp_extract, sum as spark_sum, when, lit

def count_special_characters_selected_fields(df, qc_spc_df):
    special_char_regex = r'[#\?\_\$\*~/\\|\-]'
    fields_info = [
        (row['Field_Name'], row['Treshold_splChr']) for row in qc_spc_df.collect()
    ]
    selected_fields = [field for field, _ in fields_info]
    treshold_map = {field: float(thresh) if thresh not in (None, '', 'null') else None for field, thresh in fields_info}
    all_fields = df.columns
    exprs = [
        spark_sum(when(regexp_extract(col(c).cast("string"), special_char_regex, 0) != "", 1).otherwise(0)).alias(c)
        if c in selected_fields else lit(0).alias(c)
        for c in all_fields
    ]
    total_count = df.count()
    counts_row = df.agg(*exprs).collect()[0].asDict()
    treshold_check = {c: (round((counts_row[c] / total_count) * 100, 2) if total_count > 0 else None) for c in all_fields}
    result = [
        {
            "FIELDNAME": c,
            "SPECIAL_CHAR_COUNT": counts_row[c],
            "isspecialchar": (
                "ERROR" if c in selected_fields and treshold_map.get(c) is not None and treshold_check.get(c) is not None and treshold_check[c] >= treshold_map[c]
                else None
            )
        }
        for c in all_fields
    ]
    from pyspark.sql.types import StructType, StructField, StringType, IntegerType
    schema = StructType([
        StructField('FIELDNAME', StringType(), True),
        StructField('SPECIAL_CHAR_COUNT', IntegerType(), True),
        StructField('isspecialchar', StringType(), True)
    ])
    return spark.createDataFrame(result, schema=schema)

special_char_count_df = count_special_characters_selected_fields(df, QCInputSPC_df)
special_char_count_df.createOrReplaceTempView(f"special_char_count_df_{correlationId}_{fileDataType}")
display(special_char_count_df)

# COMMAND ----------

from pyspark.sql.functions import col, regexp_extract, sum as spark_sum, when

def count_unprintable_characters(df):
    unprintable_regex = r'[^\x00-\x7F]'
    all_fields = df.columns
    total_count = df.count()
    exprs = [
        spark_sum(when(regexp_extract(col(c).cast("string"), unprintable_regex, 0) != "", 1).otherwise(0)).alias(c)
        for c in all_fields
    ]
    counts_row = df.agg(*exprs).collect()[0].asDict()
    errorcount_percent = {c: (round((counts_row[c] / total_count) * 100, 2) if total_count > 0 else None) for c in all_fields}
    result = [
        {
            "FIELDNAME": c,
            "UNPRINTABLE_CHAR_COUNT": counts_row[c],
            "isunprintablechar": "ERROR" if errorcount_percent[c] is not None and errorcount_percent[c] > 75 else None
        }
        for c in all_fields
    ]
    from pyspark.sql.types import StructType, StructField, StringType, IntegerType
    schema = StructType([
        StructField('FIELDNAME', StringType(), True),
        StructField('UNPRINTABLE_CHAR_COUNT', IntegerType(), True),
        StructField('isunprintablechar', StringType(), True)
    ])
    return spark.createDataFrame(result, schema=schema)

unprintable_char_count_df = count_unprintable_characters(df)
unprintable_char_count_df.createOrReplaceTempView(f"unprintable_char_count_df_{correlationId}_{fileDataType}")
display(unprintable_char_count_df)

# COMMAND ----------

sql_query = f"""
SELECT
FIELD_ORDER,
FIELDNAME,
TOTALRECORDCOUNT,
POPULATEDRECORDCOUNT,
PERCENTAGE_POPULATED,
NONPOPULATEDRECORDCOUNT,
ISNULLABLE_ERRORFLAG,
MINVALUE,
MAXVALUE,
MIN_LENGTH,
MAX_LENGTH,
MINLEN_ERRORCOUNT,
MAXLEN_ERRORCOUNT,
minLen_Flag AS MINLEN_FLAG,
maxLen_Flag AS MAXLEN_FLAG,
ALLOWEDVALUE_COUNT,
ISALLOWEDVALUES,
UNPRINTABLE_CHAR_COUNT,
ISUNPRINTABLECHAR,
SPECIAL_CHAR_COUNT,
ISSPECIALCHAR,
ISFORMATCOUNT,
ISFORMCOUNT_FLAG,
ISDECIMALCOUNT,
cast(ISDECIMALCOUNT_FLAG as string) as ISDECIMALCOUNT_FLAG,
ISNUMERICCOUNT,
cast(ISNUMERICFLAG as string) as ISNUMERICFLAG,
CASE WHEN (ISNULLABLE_ERRORFLAG='ERROR' OR isAllowedValues='ERROR' OR isunprintablechar='ERROR' OR isspecialchar='ERROR' OR upper(isformcount_flag)='ERROR' OR upper(isdecimalcount_flag)='ERROR' OR upper(isNumericFlag)='ERROR' or maxLen_Flag='ERROR' OR minLen_Flag='ERROR' ) THEN 'ERROR' ELSE NULL END AS ERRORFLAG
FROM QCInputTemplateFO_df_{correlationId}_{fileDataType}
FULL OUTER JOIN result_cnt_{correlationId}_{fileDataType} USING (FIELDNAME)
FULL OUTER JOIN minmax_det_{correlationId}_{fileDataType} USING (FIELDNAME)
FULL OUTER JOIN nullable_error_df_{correlationId}_{fileDataType} USING (FIELDNAME)
FULL OUTER JOIN allowed_values_error_df_{correlationId}_{fileDataType} USING (FIELDNAME)
FULL OUTER JOIN unprintable_char_count_df_{correlationId}_{fileDataType} USING (FIELDNAME)
FULL OUTER JOIN special_char_count_df_{correlationId}_{fileDataType} USING (FIELDNAME)
FULL OUTER JOIN format_error_df_{correlationId}_{fileDataType} USING (FIELDNAME)
FULL OUTER JOIN decimal_error_df_{correlationId}_{fileDataType} USING (FIELDNAME)
FULL OUTER JOIN numeric_error_df_{correlationId}_{fileDataType} USING (FIELDNAME)
order by Field_Order
"""
# display(spark.sql(sql_query))
QCTbl=f"QC_Results_{correlationId}_{fileDataType}"
spark.sql(sql_query).createOrReplaceTempView(QCTbl)
display(spark.sql(f"SELECT * FROM {QCTbl}"))

# COMMAND ----------

# if not spark.catalog.databaseExists(f"{catalogDB}.{schemaDB}"):
#     spark.sql(f"CREATE DATABASE {catalogDB}.{schemaDB}")

# spark.sql(f"""
#     CREATE TABLE IF NOT EXISTS {catalogDB}.{schemaDB}.RAW_DATA_QC_RESULTS (
#         CID STRING,
#         RUNID STRING,
#         DOMAIN STRING,
#         FIELDNAME STRING,
#         TOTALRECORDCOUNT STRING,
#         POPULATEDRECORDCOUNT STRING,
#         NONPOPULATEDRECORDCOUNT STRING,
#         PERCENTAGE_POPULATED STRING,
#         ISSPECIALCHARACTERS STRING,
#         ISREQUIRED STRING,
#         ISDATE STRING,
#         ISNUMERIC STRING,
#         ISALLOWEDVALUES STRING,
#         MINVALUE STRING,
#         MAXVALUE STRING,
#         ERRORFLAG STRING,
#         LOAD_DATE_TIME STRING
#     )
# """)

# COMMAND ----------

import pytz
from datetime import datetime
now_utc = datetime.now(pytz.utc)
now_central = now_utc.astimezone(pytz.timezone('US/Central'))
LoadTimeStamp = now_central.strftime("%Y%m%d%H%M%S")

file_location = f"abfss://dvu@dlsoipdimain{envName}.dfs.core.windows.net/Data/{customer}/{pipelineName}/{correlationId}/{runId}/QCResults/"
filename = f"OIPDI_QCResults_{correlationId}_{fileDataType}_{LoadTimeStamp}.txt"

df = spark.sql(f"SELECT * FROM {QCTbl}")
df.coalesce(1) \
  .write \
  .option("header", "true") \
  .option("delimiter", "|") \
  .option("quote", "") \
  .mode("overwrite") \
  .csv(file_location + "temp")

csv_files = [file.path for file in dbutils.fs.ls(file_location + "temp") if file.name.endswith(".csv")]
if csv_files:
    dbutils.fs.mv(csv_files[0], file_location + filename)

runTime = time.time() - start_time

# COMMAND ----------

import json
from datetime import timedelta

runTime_td = timedelta(seconds=runTime)
hours, remainder = divmod(runTime_td.seconds, 3600)
minutes, seconds = divmod(remainder, 60)
milliseconds = int(runTime_td.microseconds / 1000)
runTime_str = f"{hours:02}:{minutes:02}:{seconds:02}:{milliseconds:03}"

dbutils.notebook.exit(json.dumps({
    "QCTable": QCTbl,
    "QCResults": file_location+filename,
    "RunTime": runTime_str,
    "Status": f"QC Check Completed Successfully for {customer} {domain} with correlationId={correlationId}"
}))