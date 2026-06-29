# Databricks notebook source
from pyspark.sql import types as T
import pyspark.sql.functions as F
 
 
def flatten(df):
    complex_fields = dict([
        (field.name, field.dataType)
        for field in df.schema.fields
        if isinstance(field.dataType, T.ArrayType) or isinstance(field.dataType, T.StructType)
    ])
   
    qualify = list(complex_fields.keys())[0] + "."
 
    while len(complex_fields) != 0:
        col_name = list(complex_fields.keys())[0]
       
        if isinstance(complex_fields[col_name], T.StructType):
            expanded = [F.col(col_name + '.' + k).alias(col_name + '_' + k)
                        for k in [ n.name for n in  complex_fields[col_name]]
                       ]
           
            df = df.select("*", *expanded).drop(col_name)
   
        elif isinstance(complex_fields[col_name], T.ArrayType):
            df = df.withColumn(col_name, F.explode_outer(col_name))
   
     
        complex_fields = dict([
            (field.name, field.dataType)
            for field in df.schema.fields
            if isinstance(field.dataType, T.ArrayType) or isinstance(field.dataType, T.StructType)
        ])
       
       
    for df_col_name in df.columns:
        df = df.withColumnRenamed(df_col_name, df_col_name.replace(qualify, ""))
 
    return df

# COMMAND ----------

from pyspark.sql.functions import explode,col,json_tuple
 
df_MASTER = spark.sql(" SELECT * FROM oipdi_member_mastering.uhcpdi_ei_postpay_member_master_1692991200000_234_postpay_mastered")
df_flat = flatten(df_MASTER)
 
display(df_flat)

#df_flat.write.mode("overwrite").option("overwriteSchema", "true").format("delta").saveAsTable("oipdi_member_mastering.uhcpdi_ei_postpay_member_master_1692991200000_234_postpay_mastered_Final")