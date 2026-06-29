# Databricks notebook source
from pyspark.sql.functions import substring, col, split, lit, when, trim

molina_claim_df = spark.read.csv("/mnt/dvu/Data/justin-test/part-00000-tid-6913189067176611874-3efa19d1-c538-422b-a729-c5f81c79cade-81-1-c000.csv")
molina_claim_df_no_fhd_ftr = molina_claim_df.filter((substring(col("_c0"),0,3) == "CHD") | (substring(col("_c0"),0,3) == "CLN"))

cols = ["_c00","_c1","_c2","_c3","_c4","_c5","_c6","_c7","_c8","_c9","_c10","_c11","_c12","_c13","_c14","_c15","_c16","_c17","_c18","_c19","_c20","_c21","_c22","_c23","_c24","_c25","_c26","_c27","_c28","_c29","_c30","_c31","_c32","_c33","_c34","_c35","_c36","_c37","_c38","_c39","_c40","_c41","_c42","_c43","_c44","_c45","_c46","_c47","_c48","_c49","_c50","_c51","_c52","_c53","_c54","_c55","_c56","_c57","_c58","_c59","_c60","_c61","_c62","_c63","_c64","_c65","_c66","_c67","_c68","_c69","_c70","_c71","_c72","_c73","_c74","_c75","_c76","_c77","_c78","_c79","_c80","_c81"]

# For loop to split out dataframe into columns defined above
for i, val in enumerate(cols):
    if i == 0:
        split_df = molina_claim_df_no_fhd_ftr.withColumn(val,split(molina_claim_df_no_fhd_ftr['_c0'],'\t').getItem(i))
    else:
        split_df = split_df.withColumn(val,split(molina_claim_df_no_fhd_ftr['_c0'],'\t').getItem(i))
    print (i, ",",val)

    
# Drop the original "value" column
split_df = split_df.drop(col('_c0'))

# Create temporary view
#split_df.createOrReplaceTempView('split_df')
#display(molina_claim_df)
display(split_df)
split_df.count()

# Partition out to 25
molina_claim_parquet_partition = split_df.repartition(25,"_c1","_c5")
molina_claim_parquet_partition.count()
#molina_claim_parquet_partition.write.parquet(mode = 'overwrite',path = "/mnt/dvu/Data/justin-test/molina-claim-parquet-split-test/")

# COMMAND ----------

molina_claim_df2 = molina_claim_df.repartition(25)
molina_claim_df2.write.csv(header='False', mode = 'overwrite',path = "/mnt/dvu/Data/justin-test/molina-claim-split-test/")

# COMMAND ----------

molina_split1_df = spark.read.csv("/mnt/dvu/Data/justin-test/molina-claim-split-test/part-00000-tid-5329660864648053802-a6cdb278-9fef-4445-a43e-329f0b7f6d3f-1680-1-c000.csv")
display(molina_split1_df)
molina_split1_df.count()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parquet Read

# COMMAND ----------

molina_claim_parquet_df = spark.read.parquet("/mnt/dvu/Data/molina/temp/postpay-claim/18months/AvalonHeadersAndLines.parquet")
molina_claim_parquet_df.display()

# COMMAND ----------

Data/justin-test/molina-claim-parquet-split-test/part-00000-tid-5328470698753602549-4f04deb2-6d14-4146-9b39-40417163fe84-1300-1-c000.snappy.parquet

# COMMAND ----------

molina_claim_parquet_partition = molina_claim_parquet_df.repartition(28,"_c1","_c5")
molina_claim_parquet_partition.count()
molina_claim_parquet_partition.write.parquet(mode = 'overwrite',path = "/mnt/dvu/Data/justin-test/molina-claim-parquet-split-test/")

# COMMAND ----------

molina_claim_partition_read = spark.read.parquet("/mnt/dvu/Data/justin-test/molina-claim-parquet-split-test/part-00000-tid-5328470698753602549-4f04deb2-6d14-4146-9b39-40417163fe84-1300-1-c000.snappy.parquet")
molina_claim_partition_read.count()
molina_claim_partition_read.display()


# COMMAND ----------

molina_claim_post_split_df = spark.read.csv("/mnt/dvu/Data/justin-test/molina-claim-parquet-split-test/part-00000-tid-5328470698753602549-4f04deb2-6d14-4146-9b39-40417163fe84-1300-1-c000.snappy.parquet")
display(molina_claim_post_split_df)


# COMMAND ----------

molina_claim_post_split_df = spark.read.csv("/mnt/dvu/Data/justin-test/molina-claim-parquet-split-test/part-00000-tid-5328470698753602549-4f04deb2-6d14-4146-9b39-40417163fe84-1300-1-c000.snappy.parquet")
display(molina_claim_post_split_df)
molina_claim_post_split_df.count()