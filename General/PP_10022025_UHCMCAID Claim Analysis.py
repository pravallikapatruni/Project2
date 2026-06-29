# Databricks notebook source
Goode, Kimberly, Washburn, Steven D and Veerapaneni, Manohar
 
Here are the new Provider files (run date 08/08/2025) -
Raw Extract:

AZ- https://dlsoipdirawtest2.blob.core.windows.net/raw-data/uhcmcaid/2025-09-04/provider-monthly/Provider_Extract_AZ/1756993090548/part-00000-tid-4021584997656814114-6351f0c4-fe95-4655-90c2-bba46f216e5f-452-1-c000.csv

FL- https://dlsoipdirawtest2.blob.core.windows.net/raw-data/uhcmcaid/2025-09-04/provider-monthly/Provider_Extract_FL/1756993676757/part-00000-tid-954843030362119693-4243a4e3-76e8-47c5-8b42-542f3e36dbbc-588-1-c000.csv
 
Json Leaf:

AZ- https://dlsoipdimaintest2.blob.core.windows.net/dvu/Data/uhcmcaid/provider-monthly/AZ/1756993090548/1/JSONLeaf.parquet/

FL- https://dlsoipdimaintest2.blob.core.windows.net/dvu/Data/uhcmcaid/provider-monthly/FL/1756993676757/1/JSONLeaf.parquet/
 
Json:

AZ- https://dlsoipdicdmtest2.blob.core.windows.net/uhcmcaid-az/provider-monthly/1756993090548/1/json/

FL- https://dlsoipdicdmtest2.blob.core.windows.net/uhcmcaid-fl/provider-monthly/1756993676757/1/json/
 

# COMMAND ----------

# MAGIC %md
# MAGIC #Provider

# COMMAND ----------

# DBTITLE 1,Az - Raw Providers - 25.09.04
from pyspark.sql.functions import *

azrawprv_oisrc = ("abfss://raw-data@dlsoipdirawtest2.dfs.core.windows.net/uhcmcaid/2025-09-04/provider-monthly/Provider_Extract_AZ/1756993090548/*.csv")


az_250904_oirawprov  = spark.read.format("text")\
    .option("header","True")\
        .option("sep",",")\
            .csv(azrawprv_oisrc)

display(az_250904_oirawprov)

display(az_250904_oirawprov.count())

        # .where(expr("PROVIDER_ID = 'P3150997'")))


# AZ- https://dlsoipdirawtest2.blob.core.windows.net/raw-data/uhcmcaid/2025-09-04/provider-monthly/Provider_Extract_AZ/1756993090548/part-00000-tid-4021584997656814114-6351f0c4-fe95-4655-90c2-bba46f216e5f-452-1-c000.csv

# COMMAND ----------

# DBTITLE 1,OiIPDI Provider Extract 25.09.05
Hi all,
Here are the new Provider files (run date From 07/09/2025 To 09/05/2025) -
Raw Extract:

AZ- https://dlsoipdirawtest2.blob.core.windows.net/raw-data/uhcmcaid/2025-09-04/provider-monthly/Provid…
https://dlsoipdirawtest2.blob.core.windows.net/raw-data/uhcmcaid/2025-09-04/provider-monthly/Provider_Extract_AZ/1757023983955/part-00000-tid-4257747107064209997-c5859bd2-17c0-4645-87dd-75e030ceabfd-181357-1-c000.csv
Json Leaf:

AZ- https://dlsoipdimaintest2.blob.core.windows.net/dvu/Data/uhcmcaid/provider-monthly/AZ/1757023983955…
Json:

AZ- https://dlsoipdicdmtest2.blob.core.windows.net/uhcmcaid-az/provider-monthly/1757023983955/1/json/

 

# COMMAND ----------

display(az_250904_dsprov.printSchema())

# COMMAND ----------

# DBTITLE 1,250904 - OI Raw Extract Az PROD
from pyspark.sql.functions import *

azrawoipprov_src = ("abfss://raw-data@dlsoipdirawtest2.dfs.core.windows.net/uhcmcaid/2025-09-04/provider-monthly/Provider_Extract_AZ/1757023983955/*.csv")

az_oi250905_rawprov = spark.read.format("text")\
    .option("header","True")\
        .option("sep",",")\
            .csv(azrawoipprov_src)

display(az_oi250905_rawprov.groupBy("PROVIDER_ID", date_format(col("PRV_DW_UPDATE_DATETIME"), "yyyy-MM-dd").alias("DW_UPDATE_DATE")).count())

az_oi250905_rawprov.write.mode("overwrite").option("overwriteSchema","true").format("delta").saveAsTable("qa_oipdi.uhcmcaid.az_250904_oirwprov")

display(az_oi250905_rawprov.count())

# COMMAND ----------

# DBTITLE 1,25.09.04 Data Stage Az - Prov Extract - Fill
from pyspark.sql.functions import *

azrawprov_src = ("abfss://goodekia@dlsoipdimaintest2.dfs.core.windows.net/uhcmcaid/SmartProv_Extract.txt")

az_250904_dsprov  = spark.read.format("text")\
    .option("header","True")\
        .option("sep","|")\
            .csv(azrawprov_src)

display(az_250904_dsprov.groupby("PRV_DW_UPDATE_DATETIME","PROVIDER_ID").count())

# Use agg to apply the min function
# min_datetime_df = az_250904_dsprov.agg(min("PRV_DW_UPDATE_DATETIME").alias("min_datetime"))
az_250904_dsprov.write.mode("overwrite").option("overwriteSchema","true").format("delta").saveAsTable("qa_oipdi.uhcmcaid.az_250904_dsrwprov")

display(az_250904_dsprov.count())





# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT DISTINCT oi.PROVIDER_ID -- COUNT(DISTINCT PROVIDER_ID) n --DISTINCT RECTYPE, PROVIDER_ID, PROV_CONTRACT_EFFECTIVE_DATE, 'oipdi' as SRC
# MAGIC FROM qa_oipdi.uhcmcaid.az_250904_oirwprov oi
# MAGIC JOIN qa_oipdi.uhcmcaid.az_oi250905_rawprov ds
# MAGIC ON oi.PROVIDER_ID = ds.PROVIDER_ID 
# MAGIC INTERSECT
# MAGIC SELECT DISTINCT 'PRV' as RECTYPE , PROVIDER_ID, PROV_CONTRACT_EFFECTIVE_DATE, 'datastage' as SRC --COUNT(*) n 
# MAGIC FROM qa_oipdi.uhcmcaid.az_250904_dsrwprov
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * -- DISTINCT PROVIDER_ID
# MAGIC FROM qa_oipdi.uhcmcaid.az_250904_dsrwprov
# MAGIC --qa_oipdi.uhcmcaid.az_250904_oirwprov
# MAGIC WHERE PROVIDER_ID in 
# MAGIC       ('002114499012', '000512540001', '002296361006', '002905429002', '000065593001')
# MAGIC ORDER BY 1
# MAGIC --LIMIT 5

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT COUNT(DISTINCT CONCAT('PRV_',PROVIDER_ID)) as ProvKey , 'datastage' as SRC --COUNT(*) n 
# MAGIC FROM qa_oipdi.uhcmcaid.az_250904_dsrwprov

# COMMAND ----------

# DBTITLE 1,Identifying Providers in DS not in OI Extract
# MAGIC %sql
# MAGIC -- SELECT DISTINCT PROVIDER_ID --COUNT(*) n 
# MAGIC -- FROM qa_oipdi.uhcmcaid.az_250904_dsrwprov
# MAGIC -- EXCEPT--INTERSECT
# MAGIC SELECT COUNT(DISTINCT concat_ws('_',RECTYPE, PROVIDER_ID)) as PROV_Key, 'oipdi' as SRC --, PROV_CONTRACT_EFFECTIVE_DATE
# MAGIC FROM qa_oipdi.uhcmcaid.az_250904_oirwprov
# MAGIC UNION ALL -- INTERSECT
# MAGIC SELECT COUNT(DISTINCT CONCAT('PRV_',PROVIDER_ID)) as ProvKey , 'datastage' as SRC --COUNT(*) n 
# MAGIC FROM qa_oipdi.uhcmcaid.az_250904_dsrwprov
# MAGIC

# COMMAND ----------

# Use agg to apply the min function
min_datetime_df = az_250904_dsprov.agg(min("PRV_DW_UPDATE_DATETIME").alias("min_datetime"))

display(min_datetime_df)

# COMMAND ----------

FCD File (Member) https://dlsoipdimaintest2.dfs.core.windows.net/goodekia/uhcmcaid/FCD_Member/MEMBER_138_MD_20250909_134637_P.DAT

# COMMAND ----------

# DBTITLE 1,AZ - 25.09.09 - FCD Provider Data
from pyspark.sql.types import *
from pyspark.sql.functions import *

customSchema = StructType([StructField("SegmentID", StringType(), True) 
                           ,StructField("_c1", StringType(), True) , StructField("_c2", StringType(), True) , StructField("_c3", StringType(), True)
                           ,StructField("_c4", StringType(), True) , StructField("_c5", StringType(), True) , StructField("_c6", StringType(), True)
                           ,StructField("_c7", StringType(), True) , StructField("_c8", StringType(), True) , StructField("_c9", StringType(), True)
                           ,StructField("_c10", StringType(), True) , StructField("_c11", StringType(), True) , StructField("_c12", StringType(), True)
                           ,StructField("_c13", StringType(), True) ,StructField("_c14", StringType(), True) ,StructField("_c15", StringType(), True)
                           ,StructField("_c16", StringType(), True)  ,StructField("_c17", StringType(), True)  ,StructField("_c18", StringType(), True)
                           ,StructField("_c19", StringType(), True)  ,StructField("_c20", StringType(), True)  ,StructField("_c21", StringType(), True)
                           ,StructField("_c22", StringType(), True) , StructField("_c23", StringType(), True) , StructField("_c24", StringType(), True)
                           ,StructField("_c25", StringType(), True) , StructField("_c26", StringType(), True) , StructField("_c27", StringType(), True)
                           ,StructField("_c28", StringType(), True) , StructField("_c29", StringType(), True) , StructField("_c30", StringType(), True)
                           ,StructField("_c31", StringType(), True) , StructField("_c32", StringType(), True) , StructField("_c33", StringType(), True)
                           ,StructField("_c34", StringType(), True) ,StructField("_c35", StringType(), True) ,StructField("_c36", StringType(), True)
                           ,StructField("_c37", StringType(), True)  ,StructField("_c38", StringType(), True)  ,StructField("_c39", StringType(), True)
                           ,StructField("_c40", StringType(), True)  ,StructField("_c41", StringType(), True)  ,StructField("_c42", StringType(), True)
                           ,StructField("_c43", StringType(), True) ,StructField("_c44", StringType(), True) ,StructField("_c45", StringType(), True)
                           ,StructField("_c46", StringType(), True)  ,StructField("_c47", StringType(), True)  ,StructField("_c48", StringType(), True)
                           ,StructField("_c49", StringType(), True)  ,StructField("_c50", StringType(), True)  ,StructField("_c51", StringType(), True)
                           ,StructField("_c52", StringType(), True) , StructField("_c53", StringType(), True) , StructField("_c54", StringType(), True)
                           ,StructField("_c55", StringType(), True) , StructField("_c56", StringType(), True) , StructField("_c57", StringType(), True)
                           ,StructField("_c58", StringType(), True) , StructField("_c59", StringType(), True) , StructField("_c60", StringType(), True)
                           ,StructField("_c61", StringType(), True) , StructField("_c62", StringType(), True) , StructField("_c63", StringType(), True)
                           ,StructField("_c64", StringType(), True)  
                            ])

uk_memb_fcddf = spark.read\
    .option("header",False)\
        .option("delimiter","|")\
            .schema(customSchema)\
                .csv("abfss://goodekia@dlsoipdimaintest2.dfs.core.windows.net/uhcmcaid/FCD_Provider/PROVIDER_138_MD_20250909_132913_P.DAT")#Case Sensitive
# https://dlsoipdimaintest2.blob.core.windows.net/goodekia/uhcmcaid/FCD_Provider/PROVIDER_138_MD_20250909_132913_P.DAT
# https://dlsoipdimaintest2.dfs.core.windows.net/goodekia/uhcmcaid/FCD_Member/MEMBER_138_MD_20250909_134637_P.DAT

display(uk_memb_fcddf)

display(uk_memb_fcddf.count()) #RecCnt - 5,955,432
    # .where(expr("_c1 = '251120547442'") | expr("_c1 = '251540683747'"))\
    #     .orderBy("_c1"))
    # RecCnt - 40,324,467

# az_memb_fcddf.write.mode("overwrite").option("overwriteSchema", "true").format("delta").saveAsTable("qa_oipdi.uhcmcaid.20250911_fcdprodmembers")


# COMMAND ----------

# DBTITLE 1,AZ - 25.09.09 - Provider Segment Counts
display(uk_memb_fcddf\
    .groupBy("SegmentId")\
        .count()\
            .orderBy("SegmentId"))

# COMMAND ----------

# DBTITLE 1,MD - 25.09.09 - FCD Provider
from pyspark.sql.types import *
from pyspark.sql.functions import *

customSchema = StructType([StructField("SegmentID", StringType(), True) 
                           ,StructField("_c1", StringType(), True) , StructField("_c2", StringType(), True) , StructField("_c3", StringType(), True)
                           ,StructField("_c4", StringType(), True) , StructField("_c5", StringType(), True) , StructField("_c6", StringType(), True)
                           ,StructField("_c7", StringType(), True) , StructField("_c8", StringType(), True) , StructField("_c9", StringType(), True)
                           ,StructField("_c10", StringType(), True) , StructField("_c11", StringType(), True) , StructField("_c12", StringType(), True)
                           ,StructField("_c13", StringType(), True) ,StructField("_c14", StringType(), True) ,StructField("_c15", StringType(), True)
                           ,StructField("_c16", StringType(), True)  ,StructField("_c17", StringType(), True)  ,StructField("_c18", StringType(), True)
                           ,StructField("_c19", StringType(), True)  ,StructField("_c20", StringType(), True)  ,StructField("_c21", StringType(), True)
                            
                            ])

md_prov_fcddf = spark.read\
    .option("header",False)\
        .option("delimiter","|")\
            .schema(customSchema)\
                .csv("abfss://goodekia@dlsoipdimaintest2.dfs.core.windows.net/uhcmcaid/FCD_Provider/PROVIDER_145_MARYLAND_MD_20250909_110251_P.DAT")#Case Sensitive
# https://dlsoipdimaintest2.blob.core.windows.net/goodekia/uhcmcaid/FCD_Provider/PROVIDER_138_MD_20250909_132913_P.DAT
# https://dlsoipdimaintest2.dfs.core.windows.net/goodekia/uhcmcaid/FCD_Member/MEMBER_138_MD_20250909_134637_P.DAT
# https://dlsoipdimaintest2.blob.core.windows.net/goodekia/uhcmcaid/FCD_Provider/PROVIDER_150_MD_20250910_005253_P.DAT

display(md_prov_fcddf)

display(md_prov_fcddf.groupBy("SegmentId")\
    .count()\
        .orderBy("SegmentId")) #RecCnt - 5,955,432
# RecCnt - 40,324,467

# az_memb_fcddf.write.mode("overwrite").option("overwriteSchema", "true").format("delta").saveAsTable("qa_oipdi.uhcmcaid.20250911_fcdprodmembers")

# https://dlsoipdimaintest2.blob.core.windows.net/goodekia/uhcmcaid/FCD_Provider/PROVIDER_145_MD_20250909_110251_P.DAT

# COMMAND ----------

# MAGIC %md
# MAGIC #Member

# COMMAND ----------

# DBTITLE 1,FCD Member Ingestion - 250911
from pyspark.sql.types import *
from pyspark.sql.functions import *

customSchema = StructType([StructField("SegmentID", StringType(), True) 
                           ,StructField("_c1", StringType(), True) , StructField("_c2", StringType(), True) , StructField("_c3", StringType(), True)
                           ,StructField("_c4", StringType(), True) , StructField("_c5", StringType(), True) , StructField("_c6", StringType(), True)
                           ,StructField("_c7", StringType(), True) , StructField("_c8", StringType(), True) , StructField("_c9", StringType(), True)
                           ,StructField("_c10", StringType(), True) , StructField("_c11", StringType(), True) , StructField("_c12", StringType(), True)
                           ,StructField("_c13", StringType(), True) ,StructField("_c14", StringType(), True) ,StructField("_c15", StringType(), True)
                           ,StructField("_c16", StringType(), True)  ,StructField("_c17", StringType(), True)  ,StructField("_c18", StringType(), True)
                           ,StructField("_c19", StringType(), True)  ,StructField("_c20", StringType(), True)  ,StructField("_c21", StringType(), True)
                           ,StructField("_c22", StringType(), True) , StructField("_c23", StringType(), True) , StructField("_c24", StringType(), True)
                           ,StructField("_c25", StringType(), True) , StructField("_c26", StringType(), True) , StructField("_c27", StringType(), True)
                           ,StructField("_c28", StringType(), True) , StructField("_c29", StringType(), True) , StructField("_c30", StringType(), True)
                           ,StructField("_c31", StringType(), True) , StructField("_c32", StringType(), True) , StructField("_c33", StringType(), True)
                           ,StructField("_c34", StringType(), True) ,StructField("_c35", StringType(), True) ,StructField("_c36", StringType(), True)
                           ,StructField("_c37", StringType(), True)  ,StructField("_c38", StringType(), True)  ,StructField("_c39", StringType(), True)
                           ,StructField("_c40", StringType(), True)  ,StructField("_c41", StringType(), True)  ,StructField("_c42", StringType(), True)
                           ,StructField("_c43", StringType(), True) ,StructField("_c44", StringType(), True) ,StructField("_c45", StringType(), True)
                           ,StructField("_c46", StringType(), True)  ,StructField("_c47", StringType(), True)  ,StructField("_c48", StringType(), True)
                           ,StructField("_c49", StringType(), True)  ,StructField("_c50", StringType(), True)  ,StructField("_c51", StringType(), True)
                           ,StructField("_c52", StringType(), True) , StructField("_c53", StringType(), True) , StructField("_c54", StringType(), True)
                           ,StructField("_c55", StringType(), True) , StructField("_c56", StringType(), True) , StructField("_c57", StringType(), True)
                           ,StructField("_c58", StringType(), True) , StructField("_c59", StringType(), True) , StructField("_c60", StringType(), True)
                           ,StructField("_c61", StringType(), True) , StructField("_c62", StringType(), True) , StructField("_c63", StringType(), True)
                           ,StructField("_c64", StringType(), True)  
                            ])

az_memb_fcddf = spark.read\
    .option("header",False)\
        .option("delimiter","|")\
            .schema(customSchema)\
                .csv("abfss://goodekia@dlsoipdimaintest2.dfs.core.windows.net/uhcmcaid/FCD_Member/MEMBER_138_AZ_MD_20250909_134637_P.DAT")#Case Sensitive

                # https://dlsoipdimaintest2.blob.core.windows.net/goodekia/uhcmcaid/FCD_Member/MEMBER_138_AZ_MD_20250909_134637_P.DAT

# https://dlsoipdimaintest2.dfs.core.windows.net/goodekia/uhcmcaid/FCD_Member/MEMBER_138_MD_20250909_134637_P.DAT

display(az_memb_fcddf)

display(az_memb_fcddf.groupBy("SegmentId")\
    .count()\
        .orderBy("SegmentId")) #RecCnt - 2,269,575
    # .where(expr("_c1 = '251120547442'") | expr("_c1 = '251540683747'"))\
    #     .orderBy("_c1"))
    # RecCnt - 40,324,467

# az_memb_fcddf.write.mode("overwrite").option("overwriteSchema", "true").format("delta").saveAsTable("qa_oipdi.uhcmcaid.20250911_fcdprodmembers")


# COMMAND ----------

# DBTITLE 1,Displaying and Counting All Segments
# MAGIC %sql
# MAGIC SELECT DISTINCT SegmentId , count(*) n
# MAGIC FROM qa_oipdi.uhcmcaid.20250911_fcdprodmembers
# MAGIC GROUP BY SegmentId with ROLLUP
# MAGIC ORDER BY 1

# COMMAND ----------

# DBTITLE 1,Need mapping Details
# MAGIC %sql
# MAGIC SELECT SegmentId, * 
# MAGIC FROM qa_oipdi.uhcmcaid.20250911_fcdprodmembers
# MAGIC WHERE SegmentId = 'CLI'
# MAGIC -- GROUP BY SegmentId WITH ROLLUP
# MAGIC ORDER BY 1

# COMMAND ----------

from pyspark.sql.types import *
from pyspark.sql.functions import *

customSchema = StructType([StructField("SegmentID", StringType(), True) 
                           ,StructField("_c1", StringType(), True) , StructField("_c2", StringType(), True) , StructField("_c3", StringType(), True)
                           ,StructField("_c4", StringType(), True) , StructField("_c5", StringType(), True) , StructField("_c6", StringType(), True)
                           ,StructField("_c7", StringType(), True) , StructField("_c8", StringType(), True) , StructField("_c9", StringType(), True)
                           ,StructField("_c10", StringType(), True) , StructField("_c11", StringType(), True) , StructField("_c12", StringType(), True)
                           ,StructField("_c13", StringType(), True) ,StructField("_c14", StringType(), True) ,StructField("_c15", StringType(), True)
                           ,StructField("_c16", StringType(), True)  ,StructField("_c17", StringType(), True)  ,StructField("_c18", StringType(), True)
                           ,StructField("_c19", StringType(), True)  ,StructField("_c20", StringType(), True)  ,StructField("_c21", StringType(), True)
                            
                            ])

ny_prov_fcddf = spark.read\
    .option("header",False)\
        .option("delimiter","|")\
            .schema(customSchema)\
                .csv("abfss://goodekia@dlsoipdimaintest2.dfs.core.windows.net/uhcmcaid/FCD_Provider/PROVIDER_150_MD_20250910_005253_P.DAT")#Case Sensitive
# https://dlsoipdimaintest2.blob.core.windows.net/goodekia/uhcmcaid/FCD_Provider/PROVIDER_138_MD_20250909_132913_P.DAT
# https://dlsoipdimaintest2.dfs.core.windows.net/goodekia/uhcmcaid/FCD_Member/MEMBER_138_MD_20250909_134637_P.DAT
# https://dlsoipdimaintest2.blob.core.windows.net/goodekia/uhcmcaid/FCD_Provider/PROVIDER_150_MD_20250910_005253_P.DAT

display(ny_prov_fcddf)

display(ny_prov_fcddf.groupBy("SegmentId")\
    .count()\
        .orderBy("SegmentId")) #RecCnt - 5,955,432
# RecCnt - 40,324,467

# az_memb_fcddf.write.mode("overwrite").option("overwriteSchema", "true").format("delta").saveAsTable("qa_oipdi.uhcmcaid.20250911_fcdprodmembers")

# https://dlsoipdimaintest2.blob.core.windows.net/goodekia/uhcmcaid/FCD_Provider/PROVIDER_145_MD_20250909_110251_P.DAT

# COMMAND ----------

# MAGIC %md
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC # Claims  
# MAGIC

# COMMAND ----------

# DBTITLE 1,Test 2 - NY - One Off
Here are the new Postpay Claims file for NY (run date From 09/09/2025 To 09/15/2025) -
Raw Extract:
Raw Extract:
NY- https://dlsoipdirawtest2.blob.core.windows.net/raw-data/uhcmcaid/2025-09-15/postpay-claim-weekly/Claim_Extract_NY/1757963705403 
Json Leaf:
NY- https://dlsoipdimaintest2.blob.core.windows.net/dvu/Data/uhcmcaid/postpay-claim-weekly/NY/1757963705403/1/JSONLeaf.parquet/
Json:
NY- https://dlsoipdicdmtest2.blob.core.windows.net/uhcmcaid-ny/provider-monthly/1757963705403/1/json/

# COMMAND ----------

# DBTITLE 1,NY - 25.09.15 - FCD Claims
from pyspark.sql.types import *
from pyspark.sql.functions import *

customSchema = StructType([StructField("SegmentID", StringType(), True) 
                           ,StructField("Claim_Id", StringType(), True) , StructField("_c2", StringType(), True) , StructField("_c3", StringType(), True)
                           ,StructField("_c4", StringType(), True) , StructField("_c5", StringType(), True) , StructField("_c6", StringType(), True)
                           ,StructField("_c7", StringType(), True) , StructField("_c8", StringType(), True) , StructField("_c9", StringType(), True)
                           ,StructField("_c10", StringType(), True) , StructField("_c11", StringType(), True) , StructField("_c12", StringType(), True)
                           ,StructField("_c13", StringType(), True) ,StructField("_c14", StringType(), True) ,StructField("_c15", StringType(), True)
                           ,StructField("_c16", StringType(), True)  ,StructField("_c17", StringType(), True)  ,StructField("_c18", StringType(), True)
                           ,StructField("_c19", StringType(), True)  ,StructField("_c20", StringType(), True)  ,StructField("_c21", StringType(), True)
                           ,StructField("_c22", StringType(), True) , StructField("_c23", StringType(), True) , StructField("_c24", StringType(), True)
                           ,StructField("_c25", StringType(), True) , StructField("_c26", StringType(), True) , StructField("_c27", StringType(), True)
                           ,StructField("_c28", StringType(), True) , StructField("_c29", StringType(), True) , StructField("_c30", StringType(), True)
                           ,StructField("_c31", StringType(), True) , StructField("_c32", StringType(), True) , StructField("_c33", StringType(), True)
                           ,StructField("_c34", StringType(), True) ,StructField("_c35", StringType(), True) ,StructField("_c36", StringType(), True)
                           ,StructField("_c37", StringType(), True)  ,StructField("_c38", StringType(), True)   
                            ])

ny_clms_0915_fcddf = spark.read\
    .option("header",False)\
        .option("delimiter","|")\
            .schema(customSchema)\
                .csv("abfss://goodekia@dlsoipdimaintest2.dfs.core.windows.net/uhcmcaid/FCD_Claim/MINCLM_150_NY_MD_20250915_100229_P.DAT")#Case Sensitive

# https://dlsoipdimaintest2.blob.core.windows.net/goodekia/uhcmcaid/FCD_Claim/MINCLM_150_NY_MD_20250915_100229_P.DAT

display(ny_clms_0915_fcddf)

display(ny_clms_0915_fcddf.count()) #RecCnt - 5,955,432
    # .where(expr("_c1 = '251120547442'") | expr("_c1 = '251540683747'"))\
    #     .orderBy("_c1"))

ny_clms_0915_fcddf.write.mode("overwrite").option("overwriteSchema", "true").format("delta").saveAsTable("qa_oipdi.uhcmcaid.20250915_fcdprodclms")


# COMMAND ----------

# DBTITLE 1,FCD - Claims by Segment
from pyspark.sql.functions import *

display(ny_clms_0915_fcddf.groupBy("SegmentId").count())

# COMMAND ----------

# DBTITLE 1,NY - 25.09.15 - Test 2 - Claims Raw
from pyspark.sql.functions import *


ny_rawt2_claims = ("abfss://raw-data@dlsoipdirawtest2.dfs.core.windows.net/uhcmcaid/2025-09-15/postpay-claim-weekly/Claim_Extract_NY/1757963705403/*.csv")

ny_250915t2_rawclms  = spark.read.format("text")\
    .option("header","True")\
        .option("sep",",")\
            .csv(ny_rawt2_claims)

display(ny_250915t2_rawclms)

display(ny_250915t2_rawclms.count())


ny_250915t2_rawclms.write.mode("overwrite").option("overwriteSchema", "true").format("delta").saveAsTable("qa_oipdi.uhcmcaid.20250915_t2claims_ny")
# Raw Extract:
# NY- https://dlsoipdirawtest2.blob.core.windows.net/raw-data/uhcmcaid/2025-09-15/postpay-claim-weekly/Cl…

# COMMAND ----------

# DBTITLE 1,Claims MD RAW
from pyspark.sql.functions import *

md_rawclaim = ("abfss://raw-data@dlsoipdirawtest2.dfs.core.windows.net/uhcmcaid/2025-09-22/postpay-claim-weekly/Claim_Extract_MD/*.csv")

md_rwclms_0922_df = spark.read.format("text")\
    .option("header","True")\
    .option("sep",",")\
    .csv(md_rawclaim)

display(md_rwclms_0922_df.groupBy(concat_ws("-", "CLAIM_ID", "SUB_LINE_CODE").alias("key")).count().orderBy("key"))

display(md_rwclms_0922_df.count()) #RecCnt - 1,740)


md_rwclms_0922_df.write.mode("overwrite").option("overwriteSchema", "true").format("delta").saveAsTable("qa_oipdi.uhcmcaid.20250922_md_rwclms")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT DISTINCT LEN(PROVIDER_IDENTIFIER) , count(*)
# MAGIC FROM qa_oipdi.uhcmcaid.20250922_md_rwclms group by LEN(PROVIDER_IDENTIFIER)

# COMMAND ----------

# DBTITLE 1,PP Claims NY raw
# MAGIC %sql
# MAGIC SELECT DISTINCT LEN(PROVIDER_IDENTIFIER) , count(*)
# MAGIC FROM qa_oipdi.uhcmcaid.20250922p_claims_ny group by LEN(PROVIDER_IDENTIFIER)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM qa_oipdi.uhcmcaid.20250922p_claims_ny where CLAIM_ID in('23F895096101', '23I287542303', '23Q883886303')

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC
# MAGIC FROM qa_oipdi.uhcmcaid.20250915_t2claims_ny

# COMMAND ----------

# DBTITLE 1,NY - 25.09.15 t2 - Claims Anomalies
# MAGIC %sql
# MAGIC WITH claim_counts AS (
# MAGIC   SELECT
# MAGIC     CONCAT_WS('_',CLAIM_ID, SUB_LINE_CODE) AS ClaimKey, CLAIM_ID, COUNT(DISTINCT ADMISSION_DATE) AS admission_date_cnt , COUNT(DISTINCT DISCHARGE_DATE) AS discharge_date_cnt
# MAGIC     , COUNT(DISTINCT USER_DEFINED_2) AS claim_type_cnt , COUNT(DISTINCT POST_DATE) AS post_date_cnt , COUNT(DISTINCT STATEMENT_FROM) AS statement_from_cnt
# MAGIC     , COUNT(DISTINCT STATEMENT_TO) AS statement_to_cnt , COUNT(DISTINCT CLAIM_PLACE_OF_SERVICE_CODE) as placeofservice_cnt, COUNT(DISTINCT PAID_DATE) AS admission_date_cnt
# MAGIC   FROM qa_oipdi.uhcmcaid.20250915_t2claims_ny
# MAGIC   GROUP BY ClaimKey, CLAIM_ID, SUB_LINE_CODE
# MAGIC )
# MAGIC SELECT
# MAGIC   DISTINCT CONCAT_WS('_', c.CLAIM_ID, c.SUB_LINE_CODE) AS ClaimKey
# MAGIC   , c.USER_DEFINED_2 AS ClaimType 
# MAGIC   , c.CLAIM_ID
# MAGIC   , c.POST_DATE
# MAGIC   , c.ADMISSION_DATE
# MAGIC   , c.DISCHARGE_DATE
# MAGIC   , c.STATEMENT_FROM
# MAGIC   , c.STATEMENT_TO
# MAGIC   , CASE
# MAGIC     WHEN cc.admission_date_cnt > 1 OR cc.discharge_date_cnt > 1 THEN 'DATE_ISSUE'
# MAGIC     WHEN cc.claim_type_cnt > 1 THEN 'CLAIM_TYPE_ISSUE'
# MAGIC     WHEN cc.post_date_cnt > 1 THEN 'POST_DATE_ISSUE'
# MAGIC     WHEN cc.statement_from_cnt > 1 THEN 'STATEMENT_FROM_ISSUE'
# MAGIC     WHEN cc.statement_to_cnt > 1 THEN 'STATEMENT_TO_ISSUE'
# MAGIC     WHEN cc.placeofservice_cnt >1 THEN 'PLACEOFSERVICE_ISSUE'
# MAGIC
# MAGIC     ELSE NULL
# MAGIC   END AS Issue_Scenario
# MAGIC   , CAST(GETDATE() as date) AS RUN_DATE
# MAGIC FROM qa_oipdi.uhcmcaid.20250915_t2claims_ny c
# MAGIC JOIN claim_counts cc
# MAGIC   ON concat_ws('_', c.CLAIM_ID, c.SUB_LINE_CODE) = cc.ClaimKey
# MAGIC   -- ON c.CLAIM_ID = cc.CLAIM_ID
# MAGIC WHERE cc.admission_date_cnt > 1   OR cc.discharge_date_cnt > 1   OR cc.claim_type_cnt > 1   OR cc.post_date_cnt > 1   OR cc.statement_from_cnt > 1   OR cc.statement_to_cnt > 1
# MAGIC ORDER BY 1, c.ADMISSION_DATE, c.DISCHARGE_DATE, ClaimType
# MAGIC
# MAGIC
# MAGIC
# MAGIC

# COMMAND ----------

# DBTITLE 1,Leaf
NY- https://dlsoipdimaintest2.blob.core.windows.net/dvu/Data/uhcmcaid/postpay-claim-weekly/NY/1757963705403/1/JSONLeaf.parquet/

# COMMAND ----------

# DBTITLE 1,Json
from pyspark.sql.functions import *

ny_t2_json = ("abfss://uhcmcaid-ny@dlsoipdicdmtest2.dfs.core.windows.net/postpay-claim-weekly/1757964146733/1/json/*.json")
# Json:
#     https://dlsoipdicdmstage.blob.core.windows.net/uhcmcaid-ny/postpay-claim-weekly/1757959913149/1/json/
# NY- https://dlsoipdicdmtest2.blob.core.windows.net/uhcmcaid-ny/provider-monthly/1757963705403/1/json/

# https://dlsoipdicdmtest2.blob.core.windows.net/uhcmcaid-ny/postpay-claim-weekly/1757964146733/1/json/
ny_json_df = spark.read.json(ny_t2_json) if spark and ny_t2_json else None

display(ny_json_df.select("claimSubmission.claimType"
                                 , "payerClaimAdjudication.payerClaimId"
                                 , "payerClaimAdjudication.payerClaimVersion"
                                 , "payerClaimAdjudication.payerClaimSequenceType"
                                 , "claimLine.payerLine.payerLineNumber"
                                 , "payerClaimAdjudication.payerClaimPostDate"
                                #  , "patientVisit.patientAdmissionDate"
                                 , "patientVisit.patientDischargeDate"
                                 , "claimLine.lineFinancials.lineBilledAmount"
                                 , "claimLine.lineFinancials.linePaidAmount"
                                 , "payerClaimAdjudication.payerClaimAdjudicationStatusCode"
                                 , "payerClaimAdjudication.payerClaimPaidDate"
                                 , "claimLine.payerLineAdjudication.payerAdjudicatedLineProcedureCode"
                                 , "claimSubmissionInst.claimStatementFromDate"
                                 , "claimSubmissionInst.claimStatementToDate"
                                 , "providerBilling.billingProviderNpi"
                                 , "providerRendering.renderingProviderNpi"
                                 , "providerRendering.renderingProviderClientIdSourceSystem"
                                 , "providerServiceLocation.serviceLocationNpi"
                                #  , "providerServiceLocation.serviceLocationStreetAddress2"
                                #  , "providerServiceLocation.serviceLocationCity"
                                #  , "providerServiceLocation.serviceLocationState"
                                #  , "payerClaimAdjudication.payerClaimAdjudicationDate"
)
    .where(expr("payerClaimAdjudication.payerClaimId = '24M004176900'") | expr("payerClaimAdjudication.payerClaimId = 'RA6266511600'"))
    #        | expr("payerClaimAdjudication.payerClaimId = '22B955161000'") | expr("payerClaimAdjudication.payerClaimId = 'RA7272641000'")
    #        | expr("payerClaimAdjudication.payerClaimId = '22C194595200'")| expr("payerClaimAdjudication.payerClaimId = '22C173923501'")
    #        | expr("payerClaimAdjudication.payerClaimId = '22C173923500'") | expr("payerClaimAdjudication.payerClaimId = '22C194595200'")
    #        | expr("payerClaimAdjudication.payerClaimId = '250550146012'") | expr("payerClaimAdjudication.payerClaimId = '251120547442'")
    #        | expr("payerClaimAdjudication.payerClaimId = '251180107381'") | expr("payerClaimAdjudication.payerClaimId = '251400704747'")
    #        | expr("payerClaimAdjudication.payerClaimId = '251400769814'")| expr("payerClaimAdjudication.payerClaimId = '251460103580'")
    #        | expr("payerClaimAdjudication.payerClaimId = '251460150258'") | expr("payerClaimAdjudication.payerClaimId = '251540683746'")
    #        | expr("payerClaimAdjudication.payerClaimId = '251540683747'")| expr("payerClaimAdjudication.payerClaimId = '251540931499'")
    #        | expr("payerClaimAdjudication.payerClaimId = '251550535032'") | expr("payerClaimAdjudication.payerClaimId = '251610385739'")
    #        | expr("payerClaimAdjudication.payerClaimId = '251480451445'")
# )\
.orderBy("payerClaimAdjudication.payerClaimId","payerClaimAdjudication.payerClaimVersion", "claimSubmission.claimFrequencyOfSubmissionCode"
        ,"medicalClaimRecord.medicalClaimEnrichment.medicalClaimDerived.medicalClaimRecordDerivedKey"))

display(ny_json_df.count())


# COMMAND ----------

display(ny_json_df.groupBy("claimSubmission.claimType"
                                 , "payerClaimAdjudication.payerClaimId"
                                 , "payerClaimAdjudication.payerClaimVersion"
                                 , "payerClaimAdjudication.payerClaimSequenceType")\
                                     .count()\
                                         .orderBy("payerClaimAdjudication.payerClaimId", "payerClaimAdjudication.payerClaimVersion"))

# COMMAND ----------

display(ny_250915_fcdclms.columns)

# COMMAND ----------

from pyspark.sql.functions import*

display(ny_250915_fcdclms\
    .where(expr("MINCLM = '24M004176900'")))
           
#            display(ny_250915_fcdclms.groupBy("HDR").count())groupBy("HDR").count())

# 24M004176900


# COMMAND ----------

# DBTITLE 1,25.09.15 - FCD Claims - NY
from pyspark.sql.functions import *


ny_fcd_claims = ("abfss://goodekia@dlsoipdimaintest2.dfs.core.windows.net/uhcmcaid/FCD_Claim/MINCLM_150_NY_MD_20250915_100229_P.DAT")

ny_250915_fcdclms  = spark.read.format("text")\
    .option("header","True")\
        .option("sep","|")\
            .csv(ny_fcd_claims)

display(ny_250915_fcdclms.groupBy("HDR").count())

#.groupBy("_c1").count())

display(ny_250915_fcdclms.count())
# uhcmcaid/FCD_Claim/MINCLM_150_NY_MD_20250909_102530_P.DAT
# https://dlsoipdimaintest2.dfs.core.windows.net/goodekia/uhcmcaid/FCD_Claim/MINCLM_150_NY_MD_20250915_100229_P.DAT
# https://dlsoipdimaintest2.dfs.core.windows.net/goodekia/uhcmcaid/FCD_Claim/MINCLM_150_NY_MD_20250915_100229_P.DAT
# https://dlsoipdimaintest2.blob.core.windows.net/goodekia/uhcmcaid/FCD_Claim/MINCLM_150_NY_MD_20250915_100229_P.DAT

# COMMAND ----------

# DBTITLE 1,Sample
# MAGIC %sql
# MAGIC
# MAGIC SELECT DISTINCT Claim_Id, *
# MAGIC FROM qa_oipdi.uhcmcaid.20250915_fcdprodclms
# MAGIC ORDER BY 1
# MAGIC

# COMMAND ----------

# MAGIC %fs
# MAGIC ls('abfss://goodekiaa@dlsoipdimaintest2.dfs.core.windows.net/uhcmcaid')

# COMMAND ----------

# DBTITLE 1,Texas Claims - Raw Columns
display(tx_250915t2_rawclms.columns)

# COMMAND ----------

# DBTITLE 1,25.09.15 - OI TX - Claims - Raw
from pyspark.sql.functions import *

tx_rawt2_claims = ("abfss://raw-data@dlsoipdirawtest2.dfs.core.windows.net/uhcmcaid/2025-09-15/postpay-claim-weekly/Claim_Extract_TX/1757971272654/*.csv")

tx_250915t2_rawclms  = spark.read.format("text")\
    .option("header","True")\
        .option("sep",",")\
            .csv(tx_rawt2_claims)

display(tx_250915t2_rawclms)#.groupBy(date_format(col("")))

display(tx_250915t2_rawclms.count())


tx_250915t2_rawclms.write.mode("overwrite").option("overwriteSchema", "true").format("delta").saveAsTable("qa_oipdi.uhcmcaid.20250915_t2claims_tx")
# Raw Extract: 1337383

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT len(PROVIDER_IDENTIFIER), count(*) FROM qa_oipdi.uhcmcaid.20250915_t2claims_tx GROUP BY len(PROVIDER_IDENTIFIER)

# COMMAND ----------

# DBTITLE 1,25.09.15 - TX - Claims - Keys and Claims
# MAGIC %sql
# MAGIC
# MAGIC SELECT COUNT(DISTINCT CLAIM_ID) ClaimCnt, COUNT(DISTINCT (concat_ws('_',CLAIM_ID, SUB_LINE_CODE))) ClaimKeyCount
# MAGIC FROM qa_oipdi.uhcmcaid.20250915_t2claims_tx
# MAGIC

# COMMAND ----------

# DBTITLE 1,25.09.15 - TX FCD - Claims (Table)
# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM qa_oipdi.uhcmcaid.20250915_fcd_tx_clms
# MAGIC LIMIT 25

# COMMAND ----------

# DBTITLE 1,25.09.15 - FCD- TX - Claims
from pyspark.sql.types import *
from pyspark.sql.functions import *

customSchema = StructType([StructField("SegmentID", StringType(), True) 
                           ,StructField("Claim_Id", StringType(), True) , StructField("_c2", StringType(), True) , StructField("_c3", StringType(), True)
                           ,StructField("_c4", StringType(), True) , StructField("_c5", StringType(), True) , StructField("_c6", StringType(), True)
                           ,StructField("_c7", StringType(), True) , StructField("_c8", StringType(), True) , StructField("_c9", StringType(), True)
                           ,StructField("_c10", StringType(), True) , StructField("_c11", StringType(), True) , StructField("_c12", StringType(), True)
                           ,StructField("_c13", StringType(), True) ,StructField("_c14", StringType(), True) ,StructField("_c15", StringType(), True)
                           ,StructField("_c16", StringType(), True)  ,StructField("_c17", StringType(), True)  ,StructField("_c18", StringType(), True)
                           ,StructField("_c19", StringType(), True)  ,StructField("_c20", StringType(), True)  ,StructField("_c21", StringType(), True)
                           ,StructField("_c22", StringType(), True) , StructField("_c23", StringType(), True) , StructField("_c24", StringType(), True)
                           ,StructField("_c25", StringType(), True) , StructField("_c26", StringType(), True) , StructField("_c27", StringType(), True)
                           ,StructField("_c28", StringType(), True) , StructField("_c29", StringType(), True) , StructField("_c30", StringType(), True)
                           ,StructField("_c31", StringType(), True) , StructField("_c32", StringType(), True) , StructField("_c33", StringType(), True)
                           ,StructField("_c34", StringType(), True) ,StructField("_c35", StringType(), True) ,StructField("_c36", StringType(), True)
                           ,StructField("_c37", StringType(), True) 
                            ])

tx_clms_fcddf = spark.read\
    .option("header",False)\
        .option("delimiter","|")\
            .schema(customSchema)\
                .csv("abfss://goodekia@dlsoipdimaintest2.dfs.core.windows.net/uhcmcaid/FCD_Claim/MINCLM_154_TX_MD_20250915_095639_P.DAT")#Case Sensitive

# https://dlsoipdimaintest2.blob.core.windows.net/goodekia/uhcmcaid/FCD_Claim/MINCLM_154_TX_MD_20250915_095639_P.DAT


display(tx_clms_fcddf.groupBy("SegmentID").count())

display(tx_clms_fcddf.count()) #RecCnt - 5,955,432
    # .where(expr("_c1 = '251120547442'") | expr("_c1 = '251540683747'"))\
    #     .orderBy("_c1"))
    # RecCnt - 40,324,467

# tx_clms_fcddf.write.mode("overwrite").option("overwriteSchema", "true").format("delta").saveAsTable("qa_oipdi.uhcmcaid.20250915_fcd_tx_clms")


# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.types import *

display(tx_clms_fcddf\
    .where(expr("SegmentId = 'CLM'"))\
        .orderBy("Claim_Id"))


# COMMAND ----------

# DBTITLE 1,25.09.15 - OI TX Claims - Json
from pyspark.sql.functions import *

tx_t2_json = ("abfss://uhcmcaid-tx@dlsoipdicdmtest2.dfs.core.windows.net/postpay-claim-weekly/1757971272654/1/json/*.json")

tx_json_df = spark.read.json(tx_t2_json) 

display(tx_json_df.select("claimSubmission.claimType"
                                 , "payerClaimAdjudication.payerClaimId"
                                 , "payerClaimAdjudication.payerClaimVersion"
                                 , "payerClaimAdjudication.payerClaimSequenceType"
                                 , "payerClaimAdjudication.payerClaimId"
                                 , "claimLine.payerLine.payerLineNumber"
                                 , "payerClaimAdjudication.payerClaimPostDate"
                                #  , "patientVisit.patientAdmissionDate"
                                 , "patientVisit.patientDischargeDate"
                                 , "claimLine.lineFinancials.lineBilledAmount"
                                 , "claimLine.lineFinancials.linePaidAmount"
                                 , "payerClaimAdjudication.payerClaimAdjudicationStatusCode"
                                 , "payerClaimAdjudication.payerClaimPaidDate"
                                 , "claimLine.payerLineAdjudication.payerAdjudicatedLineProcedureCode"
                                 , "claimSubmissionInst.claimStatementFromDate"
                                 , "claimSubmissionInst.claimStatementToDate"
                                 , "providerBilling.billingProviderNpi"
                                 , "providerRendering.renderingProviderNpi"
                                 , "providerRendering.renderingProviderClientIdSourceSystem"
                                 , "providerServiceLocation.serviceLocationNpi"
                                #  , "providerServiceLocation.serviceLocationStreetAddress2"
                                #  , "providerServiceLocation.serviceLocationCity"
                                #  , "providerServiceLocation.serviceLocationState"
                                #  , "payerClaimAdjudication.payerClaimAdjudicationDate"
)
    .where(expr("payerClaimAdjudication.payerClaimId = '012025041609368800B'") | expr("payerClaimAdjudication.payerClaimId = '012025041609911400B'")
           | expr("payerClaimAdjudication.payerClaimId = '012025041610540900B'") | expr("payerClaimAdjudication.payerClaimId = '012025052909589400A'")
           | expr("payerClaimAdjudication.payerClaimId = '012025053009097100A'")| expr("payerClaimAdjudication.payerClaimId = '012025060403078200B'"))\
               .orderBy("payerClaimAdjudication.payerClaimId","payerClaimAdjudication.payerClaimVersion", "claimSubmission.claimFrequencyOfSubmissionCode"
        ,"medicalClaimRecord.medicalClaimEnrichment.medicalClaimDerived.medicalClaimRecordDerivedKey"))

display(tx_json_df.count())


# COMMAND ----------

display(tx_json_df\
    .groupBy("payerClaimAdjudication.payerClaimId","medicalClaimRecord.medicalClaimEnrichment.medicalClaimDerived.medicalClaimRecordDerivedKey")\
        .count()\
            .orderBy("payerClaimAdjudication.payerClaimId"))

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- SELECT DISTINCT Claim_Id--, COUNT(*) n 
# MAGIC -- FROM qa_oipdi.uhcmcaid.20250915_fcd_tx_clms
# MAGIC -- EXCEPT --INTERSECT
# MAGIC SELECT DISTINCT CLAIM_ID 
# MAGIC FROM qa_oipdi.uhcmcaid.20250915_t2claims_tx
# MAGIC EXCEPT
# MAGIC SELECT DISTINCT Claim_Id--, COUNT(*) n 
# MAGIC FROM qa_oipdi.uhcmcaid.20250915_fcd_tx_clms
# MAGIC -- GROUP BY Claim_Id
# MAGIC ORDER BY 1

# COMMAND ----------

# DBTITLE 1,Tx- Claims - Anomaly Identification
# MAGIC %sql
# MAGIC WITH claim_counts AS (
# MAGIC   SELECT
# MAGIC     CONCAT_WS('_',CLAIM_ID, SUB_LINE_CODE) AS ClaimKey, CLAIM_ID, COUNT(DISTINCT ADMISSION_DATE) AS admission_date_cnt , COUNT(DISTINCT DISCHARGE_DATE) AS discharge_date_cnt
# MAGIC     , COUNT(DISTINCT USER_DEFINED_2) AS claim_type_cnt , COUNT(DISTINCT POST_DATE) AS post_date_cnt , COUNT(DISTINCT STATEMENT_FROM) AS statement_from_cnt
# MAGIC     , COUNT(DISTINCT STATEMENT_TO) AS statement_to_cnt , COUNT(DISTINCT CLAIM_PLACE_OF_SERVICE_CODE) as placeofservice_cnt
# MAGIC   FROM qa_oipdi.uhcmcaid.20250915_t2claims_tx
# MAGIC   GROUP BY ClaimKey, CLAIM_ID, SUB_LINE_CODE
# MAGIC )
# MAGIC SELECT
# MAGIC   DISTINCT CONCAT_WS('_', c.CLAIM_ID, c.SUB_LINE_CODE) AS ClaimKey
# MAGIC   , c.USER_DEFINED_2 AS ClaimType 
# MAGIC   , c.CLAIM_ID
# MAGIC   , c.POST_DATE
# MAGIC   , c.ADMISSION_DATE
# MAGIC   , c.DISCHARGE_DATE
# MAGIC   , c.STATEMENT_FROM
# MAGIC   , c.STATEMENT_TO
# MAGIC   , c.CLAIM_PLACE_OF_SERVICE_CODE
# MAGIC   , CASE
# MAGIC     WHEN cc.admission_date_cnt > 1 OR cc.discharge_date_cnt > 1 THEN 'ADM_DISC_DATE_ISSUE'
# MAGIC     WHEN cc.claim_type_cnt > 1 THEN 'CLAIM_TYPE_ISSUE'
# MAGIC     WHEN cc.post_date_cnt > 1 THEN 'POST_DATE_ISSUE'
# MAGIC     WHEN cc.statement_from_cnt > 1 THEN 'STATEMENT_FROM_ISSUE'
# MAGIC     WHEN cc.statement_to_cnt > 1 THEN 'STATEMENT_TO_ISSUE'
# MAGIC     WHEN cc.placeofservice_cnt >1 THEN 'PLACEOFSERVICE_ISSUE'
# MAGIC     ELSE NULL
# MAGIC   END AS Issue_Scenario
# MAGIC   , CAST(GETDATE() as date) AS RUN_DATE
# MAGIC FROM qa_oipdi.uhcmcaid.20250915_t2claims_tx c
# MAGIC JOIN claim_counts cc
# MAGIC   ON concat_ws('_', c.CLAIM_ID, c.SUB_LINE_CODE) = cc.ClaimKey
# MAGIC   -- ON c.CLAIM_ID = cc.CLAIM_ID
# MAGIC WHERE cc.admission_date_cnt > 1   OR cc.discharge_date_cnt > 1   OR cc.claim_type_cnt > 1   OR cc.post_date_cnt > 1   OR cc.statement_from_cnt > 1   OR cc.statement_to_cnt > 1
# MAGIC ORDER BY 1, c.ADMISSION_DATE, c.DISCHARGE_DATE, ClaimType
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 377849-349592
# MAGIC --28,257

# COMMAND ----------

# DBTITLE 1,25.09.22 - Claims
Raw Extract:
NY- https://dlsoipdirawtest2.blob.core.windows.net/raw-data/uhcmcaid/2025-09-15/postpay-claim-weekly/Claim_Extract_NY/*.csv
Json Leaf:
NY- https://dlsoipdimaintest2.blob.core.windows.net/dvu/Data/uhcmcaid/postpay-claim-weekly/NY/1758555825391/1/JSONLeaf.parquet/
Json:
NY- https://dlsoipdicdmtest2.blob.core.windows.net/uhcmcaid-ny/provider-monthly/1758555825391/1/json/
 

# COMMAND ----------

# DBTITLE 1,Claims and Key Counts
# MAGIC %sql
# MAGIC
# MAGIC SELECT DISTINCT COUNT(DISTINCT CLAIM_ID) as ClaimCount
# MAGIC , COUNT(DISTINCT concat_ws('_',CLAIM_ID, SUB_LINE_CODE)) as ClaimKey_Cnt
# MAGIC , 236495 - 204221 as Delta
# MAGIC FROM qa_oipdi.uhcmcaid.20250915_t2claims_ny

# COMMAND ----------

# DBTITLE 1,Reversals
# MAGIC %sql
# MAGIC SELECT DISTINCT COUNT(DISTINCT concat_ws('_',CLAIM_ID, SUB_LINE_CODE)) as Reversals
# MAGIC FROM qa_oipdi.uhcmcaid.20250915_t2claims_ny
# MAGIC WHERE SUB_LINE_CODE = 'R'

# COMMAND ----------

# DBTITLE 1,Raw Data
from pyspark.sql.functions import *


ny_rawt2_claims = ("abfss://raw-data@dlsoipdirawtest2.dfs.core.windows.net/uhcmcaid/2025-09-15/postpay-claim-weekly/Claim_Extract_NY/1757963705403/*.csv")

ny_250915t2_rawclms  = spark.read.format("text")\
    .option("header","True")\
        .option("sep",",")\
            .csv(ny_rawt2_claims)

display(ny_250915t2_rawclms\
    .where(expr("CLAIM_ID = '24M004176900'") | expr("CLAIM_ID = '24M004176900'")
           | expr("CLAIM_ID = '24M004176901'") | expr("CLAIM_ID = '25A308743300'")
           | expr("CLAIM_ID = '25L371751500'") | expr("CLAIM_ID = '25L371751501'")
           | expr("CLAIM_ID = '25L627175801'") | expr("CLAIM_ID = '25O968674600'")
           | expr("CLAIM_ID = '25P648622300'") | expr("CLAIM_ID = 'RA8916283200'")
           | expr("CLAIM_ID = 'RA9761304200'") | expr("CLAIM_ID = 'RB0436704300'")
           | expr("CLAIM_ID = 'RB0657614700'") | expr("CLAIM_ID = 'RB0735542900'")
           | expr("CLAIM_ID = 'RB0756835500'") | expr("CLAIM_ID = 'RB0766325400'")
           | expr("CLAIM_ID = 'RB0779713100'") | expr("CLAIM_ID = 'RB0997628100'") 
           | expr("CLAIM_ID = 'RB0997862000'") | expr("CLAIM_ID = 'RB1041569900'")
           | expr("CLAIM_ID = 'RB1112903700'") | expr("CLAIM_ID = 'RB0268801500'")
           | expr("CLAIM_ID = 'RA4796070800'") | expr("CLAIM_ID = 'RA6266511600'"))\
               .orderBy("CLAIM_ID", "SUB_LINE_CODE", "SERVICE_LINE_NUMBER")) 

display(ny_250915t2_rawclms.count())


# ny_250915t2_rawclms.write.mode("overwrite").option("overwriteSchema", "true").format("delta").saveAsTable("qa_oipdi.uhcmcaid.20250915_t2claims_ny")
# Raw Extract:
# NY- https://dlsoipdirawtest2.blob.core.windows.net/raw-data/uhcmcaid/2025-09-15/postpay-claim-weekly/Cl…

# COMMAND ----------

# DBTITLE 1,Leaf
ny_Leaf = ("abfss://dvu@dlsoipdimaintest2.dfs.core.windows.net/Data/uhcmcaid/postpay-claim-weekly/NY/1758555825391/1/JSONLeaf.parquet/")

ny_clms_Leaf_df = spark.read.parquet(ny_Leaf)

display(ny_clms_Leaf_df\
    .orderBy("payerClaimId","payerClaimVersion","payerClaimSequenceType").limit(1000))


# Json Leaf:
# NY- https://dlsoipdimaintest2.blob.core.windows.net/dvu/Data/uhcmcaid/postpay-claim-weekly/NY/1758555825391/1/JSONLeaf.parquet/

# COMMAND ----------

display(ny_0922_json_df.printSchema())

# COMMAND ----------

# DBTITLE 1,Json
from pyspark.sql.functions import *

ny_0922_json = ("abfss://uhcmcaid-ny@dlsoipdicdmtest2.dfs.core.windows.net/postpay-claim-weekly/1758555825391/1/json/*.json")
# Json:

# https://dlsoipdicdmtest2.blob.core.windows.net/uhcmcaid-ny/postpay-claim-weekly/1758555825391/1/json

# https://dlsoipdicdmtest2.blob.core.windows.net/uhcmcaid-ny/postpay-claim-weekly/1757964146733/1/json/
ny_0922_json_df = spark.read.json(ny_0922_json) if spark and ny_0922_json else None

display(ny_0922_json_df\
        .select("claimSubmission.claimType"
                                 , "payerClaimAdjudication.payerClaimId" , "payerClaimAdjudication.payerClaimVersion"  , "payerClaimAdjudication.payerClaimSequenceType"
                                 , "claimSubmissionInst.claimTypeOfBillCode" 
                                
                                 , "memberSubscriber.subscriberHealthplanContractId", "memberSubscriber.subscriberMasterClientId", "memberSubscriber.subscriberMedicaidId"
                                 , "memberPatient.patientClientMasterId"

                                 , "claimLine.payerLineAdjudication.payerLineAdjudicationDate" , "claimLine.payerLine.payerLineNumber" , "payerClaimAdjudication.payerClaimPostDate"

                                 , "memberpatient.patientClientId", "patientVisit.patientAdmissionDate" , "patientVisit.patientDischargeDate"  , "claimSubmissionInst.claimStatementFromDate"
                                 , "claimSubmissionInst.claimStatementToDate"

                                 , "claimLine.lineFinancials.lineBilledAmount" , "claimLine.lineFinancials.linePaidAmount"  , "payerClaimAdjudication.payerClaimAdjudicationStatusCode"
                                 , "payerClaimAdjudication.payerClaimPaidDate" , "claimLine.payerLineAdjudication.payerAdjudicatedLineProcedureCode"
                                 , "patientVisitInst.patientDischargeStatusCode"
                                
                                 , "providerBilling.billingProviderClientId", "providerBilling.billingProviderNpi", "providerBilling.billingProviderAlternateId"
                                 , "providerRendering.renderingProviderClientId","providerRendering.renderingProviderNpi"#, "providerRendering.renderingProviderAlternateId"
                                 , "providerRendering.renderingProviderClientIdSourceSystem"

                                 
                                 , "providerReferring.referringProviderClientId", "providerReferring.referringProviderNpi", "providerReferring.referringProviderClientIdSourceSystem"

                                 , "providerServiceLocation.serviceLocationClientId", "providerServiceLocation.serviceLocationNpi" 
                                 , "providerServiceLocation.serviceLocationProviderClientIdSourceSystem"

                                 , "healthcareCodeInstDrg.submittedDrgSeverityLevelOfIllness" , "healthcareCodeInstPrincipalDx.principalDiagnosisCode"
                                 , "claimLine.lineProviderRendering.lineRenderingProviderStreetAddress1" 
                                #  , "providerServiceLocation.serviceLocationStreetAddress2"
                                #  , "providerServiceLocation.serviceLocationCity"
                                #  , "providerServiceLocation.serviceLocationState"
                                #  , "payerClaimAdjudication.payerClaimAdjudicationDate"


                                #  , "payerLineAdjudication.payerAdjudicatedLineProcedureCode"
                                 , "claimSubmissionProf.claimPlaceOfServiceCode"
                                 
# 
# ---RB0268801500      RA4796070800   RA6266511600
)
    .where(expr("payerClaimAdjudication.payerClaimId = '24M004176900'")| expr("payerClaimAdjudication.payerClaimId = '24M004176900_R'")
           | expr("payerClaimAdjudication.payerClaimId = '24M004176901'") |expr("payerClaimAdjudication.payerClaimId = '25A308743300'")
           | expr("payerClaimAdjudication.payerClaimId = '25A308743300_R'") | expr("payerClaimAdjudication.payerClaimId = '25L371751500'")
           | expr("payerClaimAdjudication.payerClaimId = '25L371751500_R'") | expr("payerClaimAdjudication.payerClaimId = '25L371751501'")
           | expr("payerClaimAdjudication.payerClaimId = '25L627175801'") | expr("payerClaimAdjudication.payerClaimId = '25O968674600'")
           | expr("payerClaimAdjudication.payerClaimId = '25P648622300'") | expr("payerClaimAdjudication.payerClaimId = 'RA8916283200'")
           | expr("payerClaimAdjudication.payerClaimId = 'RA8916283200_R'")| expr("payerClaimAdjudication.payerClaimId = 'RA9761304200'")
           | expr("payerClaimAdjudication.payerClaimId = 'RB0436704300'") | expr("payerClaimAdjudication.payerClaimId = 'RB0657614700'")
           | expr("payerClaimAdjudication.payerClaimId = 'RB0735542900'") | expr("payerClaimAdjudication.payerClaimId = 'RB0756835500'")
           | expr("payerClaimAdjudication.payerClaimId = 'RB0766325400'") | expr("payerClaimAdjudication.payerClaimId = 'RB0779713100'")
           | expr("payerClaimAdjudication.payerClaimId = 'RB0997628100'") | expr("payerClaimAdjudication.payerClaimId = 'RB0997862000'")
           | expr("payerClaimAdjudication.payerClaimId = 'RB1041569900'") |expr("payerClaimAdjudication.payerClaimId = 'RB1112903700'")
           | expr("payerClaimAdjudication.payerClaimId = 'RB0268801500'") | expr("payerClaimAdjudication.payerClaimId = 'RA4796070800'")
           | expr("payerClaimAdjudication.payerClaimId = 'RA6266511600'")
   
)\
.orderBy("payerClaimAdjudication.payerClaimId","payerClaimAdjudication.payerClaimVersion", "claimSubmission.claimFrequencyOfSubmissionCode"
        ,"medicalClaimRecord.medicalClaimEnrichment.medicalClaimDerived.medicalClaimRecordDerivedKey"))

display(ny_0922_json_df.count())



 

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.types import *

display(ny_0922_json_df\
    .groupBy(concat_ws("_",col("payerClaimAdjudication.payerClaimId"),col("payerClaimAdjudication.payerClaimSequenceType")).alias("ClaimKey")).count()\
        .orderBy(desc("count")), desc("ClaimKey"))

# COMMAND ----------

# DBTITLE 1,25.09.22 - NY - Raw
from pyspark.sql.functions import *

# NY = - https://dlsoipdirawtest2.blob.core.windows.net/raw-data/uhcmcaid/2025-09-22/postpay-claim-weekly/Claim_Extract_NY/1758567923128/*.csv


ny_Rawii = ("abfss://raw-data@dlsoipdirawtest2.dfs.core.windows.net/uhcmcaid/2025-09-22/postpay-claim-weekly/Claim_Extract_NY/1758567923128/*.csv")

ny_0922t2_rawclms  = spark.read.format("text")\
    .option("header","True")\
        .option("sep",",")\
            .csv(ny_Rawii)

display(ny_0922t2_rawclms\
    .where(expr("CLAIM_ID = '24M004176900'") | expr("CLAIM_ID = '23L075121200'")
           | expr("CLAIM_ID = '24B136555200'") | expr("CLAIM_ID = '24Q619774900'")
         )\

    #        | expr("CLAIM_ID = '25L371751500'") | expr("CLAIM_ID = '25L371751501'")
    #        | expr("CLAIM_ID = '25L627175801'") | expr("CLAIM_ID = '25O968674600'")
    #        | expr("CLAIM_ID = '25P648622300'") | expr("CLAIM_ID = 'RA8916283200'")
    #        | expr("CLAIM_ID = 'RA9761304200'") | expr("CLAIM_ID = 'RB0436704300'")
    #        | expr("CLAIM_ID = 'RB0657614700'") | expr("CLAIM_ID = 'RB0735542900'")
    #        | expr("CLAIM_ID = 'RB0756835500'") | expr("CLAIM_ID = 'RB0766325400'")
    #        | expr("CLAIM_ID = 'RB0779713100'") | expr("CLAIM_ID = 'RB0997628100'") 
    #        | expr("CLAIM_ID = 'RB0997862000'") | expr("CLAIM_ID = 'RB1041569900'")
    #        | expr("CLAIM_ID = 'RB1112903700'") | expr("CLAIM_ID = 'RB0268801500'")
    #        | expr("CLAIM_ID = 'RA4796070800'") | expr("CLAIM_ID = 'RA6266511600'"))\
               .orderBy("CLAIM_ID", "SUB_LINE_CODE", "SERVICE_LINE_NUMBER")) 

display(ny_0922t2_rawclms.count())


# ny_0922t2_rawclms.write.mode("overwrite").option("overwriteSchema", "true").format("delta").saveAsTable("qa_oipdi.uhcmcaid.20250922p_claims_ny")

# COMMAND ----------

# DBTITLE 1,NY - Raw Claims - 25.09.22
# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM qa_oipdi.uhcmcaid.20250922p_claims_ny
# MAGIC LIMIT 25

# COMMAND ----------



# COMMAND ----------

# DBTITLE 1,09.22 15:00 - Claim and Key Counts
# MAGIC %sql
# MAGIC
# MAGIC SELECT DISTINCT COUNT(DISTINCT CLAIM_ID) as ClaimCount
# MAGIC , COUNT(DISTINCT concat_ws('_',CLAIM_ID, SUB_LINE_CODE)) as ClaimKey_Cnt
# MAGIC , 216473 - 204082 as Delta
# MAGIC FROM qa_oipdi.uhcmcaid.20250922p_claims_ny
# MAGIC
# MAGIC -- qa_oipdi.uhcmcaid.20250922p_claims_ny

# COMMAND ----------

# DBTITLE 1,Adjustments & Reversals
# MAGIC %sql
# MAGIC SELECT 'Adjustments' as SRC, COUNT(DISTINCT concat_ws('_',CLAIM_ID, SUB_LINE_CODE)) as Adjstmnts_Cnt
# MAGIC , CASE WHEN SUB_LINE_CODE = 'A' THEN '2' END as PayerClaimVersion
# MAGIC FROM qa_oipdi.uhcmcaid.20250922p_claims_ny
# MAGIC GROUP BY SUB_LINE_CODE
# MAGIC HAVING SUB_LINE_CODE = 'A'
# MAGIC UNION 
# MAGIC SELECT 'Reversals' as SRC, COUNT(DISTINCT concat_ws('_',CLAIM_ID, SUB_LINE_CODE)) as Reversals_Cnt
# MAGIC , CASE WHEN SUB_LINE_CODE = 'R' THEN '2' END as PayerClaimVersion
# MAGIC FROM qa_oipdi.uhcmcaid.20250922p_claims_ny
# MAGIC GROUP BY SUB_LINE_CODE
# MAGIC HAVING SUB_LINE_CODE = 'R'    
# MAGIC UNION 
# MAGIC SELECT 'Originals' as SRC, COUNT(DISTINCT concat_ws('_', CLAIM_ID, SUB_LINE_CODE)) as Orig_Cnt
# MAGIC , CASE WHEN SUB_LINE_CODE is null THEN '1' END as PayerClaimVersion
# MAGIC FROM qa_oipdi.uhcmcaid.20250922p_claims_ny
# MAGIC GROUP BY SUB_LINE_CODE
# MAGIC HAVING (SUB_LINE_CODE = '' OR SUB_LINE_CODE is null)
# MAGIC ORDER BY 3,1
# MAGIC -- 12,391 Reversals
# MAGIC -- 5 Adjustments 

# COMMAND ----------

# DBTITLE 1,25.09.22 - 15:00 NY Json
from pyspark.sql.functions import *

ny_09221500_json = ("abfss://uhcmcaid-ny@dlsoipdicdmtest2.dfs.core.windows.net/postpay-claim-weekly/1758567923128/1/json/*.json")
# Json:

ny_0922p_json_df = spark.read.json(ny_09221500_json) if spark and ny_09221500_json else None

display(ny_0922p_json_df\
        .select("claimSubmission.claimType"
          , "payerClaimAdjudication.payerClaimId" , "payerClaimAdjudication.payerClaimVersion"  , "payerClaimAdjudication.payerClaimSequenceType"
          , "claimSubmissionInst.claimTypeOfBillCode" , "claimSubmissionProf.claimPlaceOfServiceCode"
                                
          , "memberSubscriber.subscriberHealthplanContractId", "memberSubscriber.subscriberMasterClientId", "memberSubscriber.subscriberMedicaidId"
          , "memberPatient.patientClientMasterId"

          , "claimLine.payerLineAdjudication.payerLineAdjudicationDate" , "claimLine.payerLine.payerLineNumber" , "payerClaimAdjudication.payerClaimPostDate"

          , "memberpatient.patientClientId", "patientVisit.patientAdmissionDate" , "patientVisit.patientDischargeDate"  , "claimSubmissionInst.claimStatementFromDate"
          , "claimSubmissionInst.claimStatementToDate"

          , "claimLine.lineFinancials.lineBilledAmount" , "claimLine.lineFinancials.linePaidAmount"  , "payerClaimAdjudication.payerClaimAdjudicationStatusCode"
          , "payerClaimAdjudication.payerClaimPaidDate" , "claimLine.payerLineAdjudication.payerAdjudicatedLineProcedureCode"
          , "patientVisitInst.patientDischargeStatusCode"
                                
          , "providerBilling.billingProviderClientId", "providerBilling.billingProviderNpi", "providerBilling.billingProviderAlternateId"
          , "providerRendering.renderingProviderClientId","providerRendering.renderingProviderNpi"#, "providerRendering.renderingProviderAlternateId"
          , "providerRendering.renderingProviderClientIdSourceSystem"

                                 
          , "providerReferring.referringProviderClientId", "providerReferring.referringProviderNpi", "providerReferring.referringProviderClientIdSourceSystem"

          , "providerServiceLocation.serviceLocationClientId", "providerServiceLocation.serviceLocationNpi" 
          , "providerServiceLocation.serviceLocationProviderClientIdSourceSystem"

          , "healthcareCodeInstDrg.submittedDrgSeverityLevelOfIllness" , "healthcareCodeInstPrincipalDx.principalDiagnosisCode"
          , "claimLine.lineProviderRendering.lineRenderingProviderStreetAddress1" , "claimLine.lineProviderRendering.lineRenderingProviderStreetAddress2"
          , "claimLine.lineProviderRendering.lineRenderingProviderCity"  , "claimLine.lineProviderRendering.lineRenderingProviderState"
          , "claimLine.lineProviderRendering.lineRenderingProviderZip"

          , "claimLine.lineProviderReferring.lineReferringProviderClientId" , "claimLine.lineProviderReferring.lineReferringProviderNpi"
          , "claimLine.lineProviderReferring.lineReferringProviderClientIdSourceSystem" 
                                 
                                #  , "claimLine.lineProviderProfServiceLocation.lineServiceLocationClientId" Requires spelling correction
          , "claimLine.lineProivderProfServiceLocation.lineServiceLocationClientId" , "claimLine.lineProivderProfServiceLocation.lineServiceLocationNpi"
          , "claimLine.lineProivderProfServiceLocation.lineServiceLocationStreetAddress1" #, "claimLine.lineProivderProfServiceLocation.serviceLocationStreetAddress2"
          , "claimLine.lineProivderProfServiceLocation.lineServiceLocationCity" , "claimLine.lineProivderProfServiceLocation.lineServiceLocationState"
          , "claimLine.lineProivderProfServiceLocation.lineServiceLocationZip"  , "claimLine.lineProivderProfServiceLocation.lineServiceLocationProviderClientIdSourceSystem"

          , "claimHeaderClientFields.claimHeaderClientFieldsSequenceNumber", "claimHeaderClientFields.claimHeaderClientFieldsLabel" 
          , "claimHeaderClientFields.claimHeaderClientFieldsValue"
                                
                                #  , "claimLine.lineProviderProfServiceLocation.lineServiceLocationStreetAddress1"
                                #  , "providerServiceLocation.serviceLocationStreetAddress2"
                                #  , "providerServiceLocation.serviceLocationCity"
                                #  , "providerServiceLocation.serviceLocationState"
                                #  , "payerClaimAdjudication.payerClaimAdjudicationDate"


                                #  , "payerLineAdjudication.payerAdjudicatedLineProcedureCode"
                                 
                                 
# 
# ---RB0268801500      RA4796070800   RA6266511600
)
    .where(expr("payerClaimAdjudication.payerClaimId = '24O367503800'") | expr("payerClaimAdjudication.payerClaimId = '24O367503801'")
           | expr("payerClaimAdjudication.payerClaimId = '25H805546300'") | expr("payerClaimAdjudication.payerClaimId = '25H805546300'")
           | expr("payerClaimAdjudication.payerClaimId = '100927329'") | expr("payerClaimAdjudication.payerClaimId = '23L075121200'")

)\
.orderBy("payerClaimAdjudication.payerClaimId","payerClaimAdjudication.payerClaimVersion", "claimSubmission.claimFrequencyOfSubmissionCode"
        ,"medicalClaimRecord.medicalClaimEnrichment.medicalClaimDerived.medicalClaimRecordDerivedKey"))

display(ny_0922p_json_df.count())

# 100927329

# COMMAND ----------

# DBTITLE 1,NY JSON PP
from pyspark.sql.functions import *

ny_09221500_json = ("abfss://uhcmcaid-ny@dlsoipdicdmtest2.dfs.core.windows.net/postpay-claim-weekly/1758567923128/1/json/*.json")
# Json:

ny_0922p_json_df = spark.read.json(ny_09221500_json) if spark and ny_09221500_json else None

display(ny_0922p_json_df\
        .select("claimSubmission.claimType"
          , "payerClaimAdjudication.payerClaimId" , "payerClaimAdjudication.payerClaimVersion"  , "payerClaimAdjudication.payerClaimSequenceType"
          , "claimSubmissionInst.claimTypeOfBillCode" , "claimSubmissionProf.claimPlaceOfServiceCode"
                                
          , "providerBilling.billingProviderClientId", "providerBilling.billingProviderNpi", "providerBilling.billingProviderAlternateId"
          , "providerRendering.renderingProviderClientId","providerRendering.renderingProviderNpi"#, "providerRendering.
)
#     .where(expr("payerClaimAdjudication.payerClaimId = '24O367503800'") | expr("payerClaimAdjudication.payerClaimId = '24O367503801'")
#            | expr("payerClaimAdjudication.payerClaimId = '25H805546300'") | expr("payerClaimAdjudication.payerClaimId = '25H805546300'")
#            | expr("payerClaimAdjudication.payerClaimId = '100927329'") | expr("payerClaimAdjudication.payerClaimId = '23L075121200'")

# )\
.orderBy("payerClaimAdjudication.payerClaimId","payerClaimAdjudication.payerClaimVersion", "claimSubmission.claimFrequencyOfSubmissionCode"
        ,"medicalClaimRecord.medicalClaimEnrichment.medicalClaimDerived.medicalClaimRecordDerivedKey"))

display(ny_0922p_json_df.count())

# 100927329

# COMMAND ----------

# DBTITLE 1,25.09.22 - CDM - Claims - NY
from pyspark.sql.functions import *

display(ny_0922p_json_df\
    .where(expr("payerClaimAdjudication.payerClaimId = '24O367503800'") | expr("payerClaimAdjudication.payerClaimId = '24O367503801'")
           | expr("payerClaimAdjudication.payerClaimId = '25H805546300'") | expr("payerClaimAdjudication.payerClaimId = '25H805546300'")
           | expr("payerClaimAdjudication.payerClaimId = '100927329'")
        )\
               .orderBy("payerClaimAdjudication.payerClaimId","payerClaimAdjudication.payerClaimVersion"))

# COMMAND ----------

# DBTITLE 1,Extraneous Encounters - 22.09
from pyspark.sql.functions import *

display(ny_0922_json_df\
  .groupBy("payerClaimAdjudication.payerClaimId","payerClaimAdjudication.payerClaimVersion")\
    .count()\
      .orderBy("payerClaimAdjudication.payerClaimId","payerClaimAdjudication.payerClaimVersion"))

# COMMAND ----------

# DBTITLE 1,25.09.23 - NY - Claims - Json
from pyspark.sql.functions import *

ny_0923_json = ("abfss://uhcmcaid-ny@dlsoipdicdmtest2.dfs.core.windows.net/postpay-claim-weekly/1758653549182/1/json/*.json")
# Json:

# https://dlsoipdicdmtest2.blob.core.windows.net/uhcmcaid-ny/postpay-claim-weekly/1758555825391/1/json

# https://dlsoipdicdmtest2.blob.core.windows.net/uhcmcaid-ny/postpay-claim-weekly/1757964146733/1/json/
ny_0923_json_df = spark.read.json(ny_0923_json) if spark and ny_0923_json else None

display(ny_0923_json_df\
        .select("claimSubmission.claimType"
                                 , "payerClaimAdjudication.payerClaimId" , "payerClaimAdjudication.payerClaimVersion"  , "payerClaimAdjudication.payerClaimSequenceType"
                                 , "claimSubmissionInst.claimTypeOfBillCode" 
                                
                                 , "memberSubscriber.subscriberHealthplanContractId", "memberSubscriber.subscriberMasterClientId", "memberSubscriber.subscriberMedicaidId"
                                 , "memberPatient.patientClientMasterId"

                                 , "claimLine.payerLineAdjudication.payerLineAdjudicationDate" , "claimLine.payerLine.payerLineNumber" , "payerClaimAdjudication.payerClaimPostDate"

                                 , "memberpatient.patientClientId", "patientVisit.patientAdmissionDate" , "patientVisit.patientDischargeDate"  , "claimSubmissionInst.claimStatementFromDate"
                                 , "claimSubmissionInst.claimStatementToDate"

                                 , "claimLine.lineFinancials.lineBilledAmount" , "claimLine.lineFinancials.linePaidAmount"  , "payerClaimAdjudication.payerClaimAdjudicationStatusCode"
                                 , "payerClaimAdjudication.payerClaimPaidDate" , "claimLine.payerLineAdjudication.payerAdjudicatedLineProcedureCode"
                                 , "patientVisitInst.patientDischargeStatusCode"
                                
                                 , "providerBilling.billingProviderClientId", "providerBilling.billingProviderNpi", "providerBilling.billingProviderAlternateId"
                                 , "providerRendering.renderingProviderClientId","providerRendering.renderingProviderNpi"#, "providerRendering.renderingProviderAlternateId"
                                 , "providerRendering.renderingProviderClientIdSourceSystem"

                                 
                                 , "providerReferring.referringProviderClientId", "providerReferring.referringProviderNpi", "providerReferring.referringProviderClientIdSourceSystem"

                                 , "providerServiceLocation.serviceLocationClientId", "providerServiceLocation.serviceLocationNpi" 
                                 , "providerServiceLocation.serviceLocationProviderClientIdSourceSystem"

                                 , "healthcareCodeInstDrg.submittedDrgSeverityLevelOfIllness" , "healthcareCodeInstPrincipalDx.principalDiagnosisCode"
                                 , "claimLine.lineProviderRendering.lineRenderingProviderStreetAddress1" 
                                #  , "providerServiceLocation.serviceLocationStreetAddress2"
                                #  , "providerServiceLocation.serviceLocationCity"
                                #  , "providerServiceLocation.serviceLocationState"
                                #  , "payerClaimAdjudication.payerClaimAdjudicationDate"


                                #  , "payerLineAdjudication.payerAdjudicatedLineProcedureCode"
                                 , "claimSubmissionProf.claimPlaceOfServiceCode"
                                 
# 
# ---RB0268801500      RA4796070800   RA6266511600
)
#     .where(expr("payerClaimAdjudication.payerClaimId = '24M004176900'") | expr("payerClaimAdjudication.payerClaimId = '24M004176901'")
#            | expr("payerClaimAdjudication.payerClaimId = '25A308743300'")
# )\
.orderBy("payerClaimAdjudication.payerClaimId","payerClaimAdjudication.payerClaimVersion", "claimSubmission.claimFrequencyOfSubmissionCode"
        ,"medicalClaimRecord.medicalClaimEnrichment.medicalClaimDerived.medicalClaimRecordDerivedKey"))

display(ny_0923_json_df.count())


# COMMAND ----------

# DBTITLE 1,25.09.23 - Extraneous Encounters
from pyspark.sql.functions import *

display(ny_0923_json_df\
  .groupBy("payerClaimAdjudication.payerClaimId","payerClaimAdjudication.payerClaimVersion")\
    .count()\
      .orderBy("payerClaimAdjudication.payerClaimId","payerClaimAdjudication.payerClaimVersion"))

# COMMAND ----------

# DBTITLE 1,Claim Versions and Counts
from pyspark.sql.functions import *

display(ny_0923_json_df\
  .groupBy("claimSubmission.claimFrequencyOfSubmissionCode")\
      .count()\
          .orderBy("claimSubmission.claimFrequencyOfSubmissionCode"))


# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT DISTINCT SUB_LINE_CODE, CLAIM_FREQUENCY_CODE --COUNT(DISTINCT concat_ws('_', CLAIM_ID, SUB_LINE_CODE)) n
# MAGIC FROM qa_oipdi.uhcmcaid.20250922p_claims_ny
# MAGIC --GROUP BY SUB_LINE_CODE WITH CUBE
# MAGIC ORDER BY 1

# COMMAND ----------

# DBTITLE 1,Claim Versions
# MAGIC %sql
# MAGIC SELECT CLAIM_ID, SUB_LINE_CODE, USER_DEFINED_2 as ClaimType, *
# MAGIC FROM qa_oipdi.uhcmcaid.20250922p_claims_ny
# MAGIC WHERE CLAIM_ID 
# MAGIC in 
# MAGIC (
# MAGIC SELECT DISTINCT CLAIM_ID --, COUNT(DISTINCT concat_ws('_', CLAIM_ID, SUB_LINE_CODE)) n
# MAGIC FROM qa_oipdi.uhcmcaid.20250922p_claims_ny
# MAGIC WHERE SUB_LINE_CODE = 'A')
# MAGIC ORDER BY 1, CAST(SERVICE_LINE_NUMBER as int)

# COMMAND ----------

# DBTITLE 1,A - SUB_LINE_CODE
# MAGIC %sql
# MAGIC SELECT CLAIM_ID, CAST(SERVICE_LINE_NUMBER as int) LINE_NUMBER, SUB_LINE_CODE, *--DISTINCT SUB_LINE_CODE, COUNT(DISTINCT concat_ws('_', CLAIM_ID, SUB_LINE_CODE)) n
# MAGIC FROM qa_oipdi.uhcmcaid.20250922p_claims_ny
# MAGIC WHERE SUB_LINE_CODE = 'A'
# MAGIC ORDER BY 1, 2

# COMMAND ----------

# DBTITLE 1,25.09.23 - Adjusted Claims - NY
from pyspark.sql.functions import *

ny_0923_json = ("abfss://uhcmcaid-ny@dlsoipdicdmtest2.dfs.core.windows.net/postpay-claim-weekly/1758653549182/1/json/*.json")
# Json:

# https://dlsoipdicdmtest2.blob.core.windows.net/uhcmcaid-ny/postpay-claim-weekly/1758555825391/1/json

# https://dlsoipdicdmtest2.blob.core.windows.net/uhcmcaid-ny/postpay-claim-weekly/1757964146733/1/json/
ny_0923_json_df = spark.read.json(ny_0923_json) if spark and ny_0923_json else None

display(ny_0923_json_df\
        .select("claimSubmission.claimType"
                                 , "payerClaimAdjudication.payerClaimId" , "payerClaimAdjudication.payerClaimVersion"  , "payerClaimAdjudication.payerClaimSequenceType"
                                 , "claimSubmissionInst.claimTypeOfBillCode" 
                                
                                 , "memberSubscriber.subscriberHealthplanContractId", "memberSubscriber.subscriberMasterClientId", "memberSubscriber.subscriberMedicaidId"
                                 , "memberPatient.patientClientMasterId"

                                 , "claimLine.payerLineAdjudication.payerLineAdjudicationDate" , "claimLine.payerLine.payerLineNumber" , "payerClaimAdjudication.payerClaimPostDate"

                                 , "memberpatient.patientClientId", "patientVisit.patientAdmissionDate" , "patientVisit.patientDischargeDate"  , "claimSubmissionInst.claimStatementFromDate"
                                 , "claimSubmissionInst.claimStatementToDate"

                                 , "claimLine.lineFinancials.lineBilledAmount" , "claimLine.lineFinancials.linePaidAmount"  , "payerClaimAdjudication.payerClaimAdjudicationStatusCode"
                                 , "payerClaimAdjudication.payerClaimPaidDate" , "claimLine.payerLineAdjudication.payerAdjudicatedLineProcedureCode"
                                 , "patientVisitInst.patientDischargeStatusCode"
                                
                                 , "providerBilling.billingProviderClientId", "providerBilling.billingProviderNpi", "providerBilling.billingProviderAlternateId"
                                 , "providerRendering.renderingProviderClientId","providerRendering.renderingProviderNpi"#, "providerRendering.renderingProviderAlternateId"
                                 , "providerRendering.renderingProviderClientIdSourceSystem"

                                 
                                 , "providerReferring.referringProviderClientId", "providerReferring.referringProviderNpi", "providerReferring.referringProviderClientIdSourceSystem"

                                 , "providerServiceLocation.serviceLocationClientId", "providerServiceLocation.serviceLocationNpi" 
                                 , "providerServiceLocation.serviceLocationProviderClientIdSourceSystem"

                                 , "healthcareCodeInstDrg.submittedDrgSeverityLevelOfIllness" , "healthcareCodeInstPrincipalDx.principalDiagnosisCode"
                                 , "healthcareCodeOtherDx.otherDxSequenceNumber" , "healthcareCodeOtherDx.otherDxCode"
                                 , "claimLine.lineProviderRendering.lineRenderingProviderStreetAddress1" 
                                #  , "providerServiceLocation.serviceLocationStreetAddress2"
                                #  , "providerServiceLocation.serviceLocationCity"
                                #  , "providerServiceLocation.serviceLocationState"
                                #  , "payerClaimAdjudication.payerClaimAdjudicationDate"


                                #  , "payerLineAdjudication.payerAdjudicatedLineProcedureCode"
                                 , "claimSubmissionProf.claimPlaceOfServiceCode"
                                 
# 
# ---RB0268801500      RA4796070800   RA6266511600
)
    .where(expr("payerClaimAdjudication.payerClaimId = '2525400419443022'") | expr("payerClaimAdjudication.payerClaimId = '2525400475789022'")
           | expr("payerClaimAdjudication.payerClaimId = '2525800334817832'") | expr("payerClaimAdjudication.payerClaimId = '2525800538742231'")
           | expr("payerClaimAdjudication.payerClaimId = '2525800538742232'")
)\
.orderBy("payerClaimAdjudication.payerClaimId","payerClaimAdjudication.payerClaimVersion", "claimSubmission.claimFrequencyOfSubmissionCode"
        ,"medicalClaimRecord.medicalClaimEnrichment.medicalClaimDerived.medicalClaimRecordDerivedKey"))

display(ny_0923_json_df.count())
