# Databricks notebook source
# MAGIC %md
# MAGIC #Code Begins Here

# COMMAND ----------

from pyspark.sql.window import Window
from pyspark.sql.functions import dense_rank
from datetime import datetime
import pytz

test_location = "abfss://dvu@dlsoipdimaintest2.dfs.core.windows.net/Data/ppatruni_test/Molina_parquet_split_test_Final/"
data_location = "abfss://dvu@dlsoipdimaintest2.dfs.core.windows.net/Data/ktran_test/molina/claims/"
avalon_out = "abfss://avalon@dlsoipdimaintest2.dfs.core.windows.net/ecg/client_specific_sftp_connections/molina-output/"

def delete_rename_file():
    for i in dbutils.fs.ls(data_location):
    
        if i.name == '_SUCCESS' or i.name.startswith('_committed_') or i.name.startswith('_started_'):
            dbutils.fs.rm(data_location + i.name)

        elif i.path.endswith(".txt"):
            csv_file = i.path
            dbutils.fs.mv(csv_file, avalon_out + "AVALON_HPCLAIM_DATA_"+ currentCentralTime +".txt")
            dbutils.fs.rm(data_location, recurse = True)

for i in [i.path for i in dbutils.fs.ls(test_location) if i.name.endswith("snappy.parquet")]:
    fullfilePath = i
    
    CentralTz = pytz.timezone("America/Chicago") 
    CentralTzTime = datetime.now(CentralTz)
    currentCentralTime = CentralTzTime.strftime("%Y%m%d%H%M%S")
    
    df = spark.read.parquet(fullfilePath)
    windowSpec = Window.orderBy("_c1")
    df = df.withColumn("ClaimRankID", dense_rank().over(windowSpec))
    df.createOrReplaceTempView("AVALON_HPCLAIM_SPLITS")
    
    spark.sql("""
        SELECT *
        FROM (
                SELECT *
                    ,ROW_NUMBER()OVER(PARTITION BY ClaimRankID ORDER BY ClaimRankID, RecordTypeOrderID,  ClaimLineNumber) as ORDER_ID
                 --,ROW_NUMBER()OVER(PARTITION BY ClaimNumber ORDER BY ClaimNumber, RecordTypeOrderID,  ClaimLineNumber) as ORDER_ID
                FROM (
                       SELECT 
                         "FHD" as RecordType
                         --,0 as ClaimNumber
                         ,0 as ClaimRankID
                         ,1 as RecordTypeOrderID
                         ,1 as ClaimLineNumber
                         ,CAST(CONCAT("FHD","\t","I","\t",CURRENT_DATE(),"\t",DATE_FORMAT(CURRENT_TIMESTAMP(),"HH:mm:ss"),"\t","0240","\t","PI","\t","","\t","V3.0") AS STRING) as ColumnCombined
                       FROM AVALON_HPCLAIM_SPLITS

                       UNION

                       SELECT 
                         _c0 as RecordType
                         ,ClaimRankID
                         --,REGEXP_REPLACE(_c1,"[a-zA-Z]","") as ClaimNumber
                         --,REGEXP_EXTRACT(_c1,"\\d+",0) as ClaimNumber
                         ,2 as RecordTypeOrderID
                         ,1 AS ClaimLineNumber
                         ,CONCAT(COALESCE(_c0,''),"\t",COALESCE(_c1,''),"\t",COALESCE(_c2,''),"\t",COALESCE(_c3,''),"\t",COALESCE(_c4,''),"\t"
                          ,COALESCE(_c5,''),"\t",COALESCE(_c6,''),"\t",COALESCE(_c7,''),"\t",COALESCE(_c8,''),"\t",COALESCE(_c9,''),"\t",COALESCE(_c10,''),"\t"
                          ,COALESCE(_c11,''),"\t",COALESCE(_c12,''),"\t",COALESCE(_c13,''),"\t",COALESCE(_c14,''),"\t",COALESCE(_c15,''),"\t",COALESCE(_c16,''),"\t"
                          ,COALESCE(LTRIM(RTRIM(SPLIT(_c17,"\t")[0])),''),"\t",COALESCE(LTRIM(RTRIM(SPLIT(_c18,"\t")[0])),''),"\t",COALESCE(_c19,''),"\t"
                          ,COALESCE(_c20,''),"\t",COALESCE(_c21,''),"\t",COALESCE(_c22,''),"\t",COALESCE(_c23,''),"\t",COALESCE(_c24,''),"\t",COALESCE(_c25,''),"\t"
                          ,COALESCE(_c26,''),"\t",COALESCE(_c27,''),"\t",COALESCE(_c28,''),"\t",COALESCE(_c29,''),"\t",COALESCE(_c30,''),"\t"
                          ,COALESCE(_c31,''),"\t",COALESCE(_c32,''),"\t",COALESCE(_c33,''),"\t",COALESCE(_c34,''),"\t",COALESCE(_c35,''),"\t"
                          ,COALESCE(_c36,''),"\t",COALESCE(_c37,''),"\t",COALESCE(_c38,''),"\t",COALESCE(_c39,''),"\t",COALESCE(_c40,''),"\t"
                          ,COALESCE(_c41,''),"\t",COALESCE(_c42,''),"\t",COALESCE(_c43,''),"\t",COALESCE(_c44,''),"\t",COALESCE(_c45,''),"\t",COALESCE(_c46,''),"\t"
                          ,COALESCE(_c47,''),"\t",COALESCE(_c48,''),"\t",COALESCE(_c49,''),"\t",COALESCE(_c50,''),"\t",COALESCE(_c51,''),"\t",COALESCE(_c52,''),"\t"
                          ,COALESCE(_c53,''),"\t",COALESCE(_c54,''),"\t",COALESCE(_c55,''),"\t",COALESCE(_c56,''),"\t",COALESCE(_c57,''),"\t",COALESCE(_c58,''),"\t"
                          ,COALESCE(_c59,''),"\t",COALESCE(_c60,''),"\t",COALESCE(_c61,''),"\t",COALESCE(_c62,''),"\t",COALESCE(_c63,''),"\t",COALESCE(_c64,''),"\t"
                          ,COALESCE(_c65,''),"\t",COALESCE(_c66,''),"\t",COALESCE(_c67,''),"\t",COALESCE(_c68,''),"\t",COALESCE(_c69,''),"\t",COALESCE(_c70,''),"\t"
                          ,COALESCE(_c71,''),"\t",COALESCE(_c72,''),"\t",COALESCE(_c73,''),"\t",COALESCE(_c74,''),"\t",COALESCE(_c75,''),"\t",COALESCE(_c76,''),"\t"
                          ,COALESCE(_c77,''),"\t",COALESCE(_c78,''),"\t",COALESCE(_c79,''),"\t",COALESCE(_c80,''),"\t",COALESCE(_c81,'')) as ColumnCombined
                        FROM AVALON_HPCLAIM_SPLITS
                        WHERE _c0 = 'CHD'

                        UNION 

                        SELECT 
                         _c0 as RecordType
                         ,ClaimRankID
                         --,REGEXP_REPLACE(_c1,"[a-zA-Z]","") as ClaimNumber
                         --,REGEXP_EXTRACT(_c1,"\\d+",0) as ClaimNumber
                         ,3 as RecordTypeOrderID
                         ,CAST(_c2 as INT) as ClaimLineNumber
                         ,CONCAT(COALESCE(_c0,''),"\t",COALESCE(_c1,''),"\t",COALESCE(_c2,''),"\t",COALESCE(_c3,''),"\t",COALESCE(_c4,''),"\t",COALESCE(_c5,''),"\t"
                           ,COALESCE(_c6,''),"\t",COALESCE(_c7,''),"\t",COALESCE(_c8,''),"\t",COALESCE(_c9,''),"\t",COALESCE(_c10,''),"\t",COALESCE(_c11,''),"\t"
                           ,COALESCE(_c12,''),"\t",COALESCE(_c13,''),"\t",COALESCE(_c14,''),"\t",COALESCE(_c15,''),"\t",COALESCE(_c16,''),"\t",COALESCE(_c17,''),"\t"
                           ,COALESCE(_c18,''),"\t",COALESCE(_c19,''),"\t",COALESCE(_c20,''),"\t",COALESCE(_c21,''),"\t",COALESCE(_c22,''),"\t",COALESCE(_c23,''),"\t"
                           ,COALESCE(_c24,''),"\t",COALESCE(_c25,''),"\t",COALESCE(_c26,''),"\t",COALESCE(_c27,''),"\t",COALESCE(_c28,''),"\t",COALESCE(_c29,''),"\t"
                           ,COALESCE(_c30,''),"\t",COALESCE(_c31,''),"\t",COALESCE(_c32,''),"\t",COALESCE(_c33,''),"\t",COALESCE(_c34,''),"\t",COALESCE(_c35,''),"\t"
                           ,COALESCE(_c36,''),"\t",COALESCE(_c37,''),"\t",COALESCE(_c38,''),"\t",COALESCE(_c39,''),"\t",COALESCE(_c40,''),"\t",COALESCE(_c41,''),"\t"
                           ,COALESCE(_c42,''),"\t",COALESCE(_c43,''),"\t",COALESCE(_c44,''),"\t",COALESCE(_c45,''),"\t",COALESCE(_c46,''),"\t",COALESCE(_c47,''),"\t"
                           ,COALESCE(_c48,''),"\t",COALESCE(_c49,''),"\t",COALESCE(_c50,''),"\t",COALESCE(_c51,''),"\t",COALESCE(_c52,''),"\t",COALESCE(_c53,''),"\t"
                           ,COALESCE(_c54,''),"\t",COALESCE(_c55,''),"\t",COALESCE(_c56,''),"\t",COALESCE(_c57,''),"\t",COALESCE(_c58,''),"\t",COALESCE(_c59,''),"\t"
                           ,COALESCE(_c60,''),"\t",COALESCE(_c61,''),"\t",COALESCE(_c62,''),"\t",COALESCE(_c63,''),"\t",COALESCE(_c64,''),"\t",COALESCE(_c65,''),"\t"
                           ,COALESCE(_c66,''),"\t",COALESCE(_c67,''),"\t",COALESCE(_c68,''),"\t",COALESCE(_c69,''),"\t",COALESCE(_c70,''),"\t",COALESCE(_c71,''),"\t"
                           ,COALESCE(_c72,''),"\t",COALESCE(_c73,''),"\t",COALESCE(_c74,''),"\t",COALESCE(_c75,''),"\t",COALESCE(_c76,''),"\t",COALESCE(_c77,''),"\t"
                           ,COALESCE(_c78,'')) as ColumnCombined
                        FROM AVALON_HPCLAIM_SPLITS
                        WHERE _c0 = 'CLN'

                        UNION 

                        SELECT 
                          "FTR" as RecordType
                          --,ClaimNumber
                          ,ClaimRankID
                          ,4 as RecordTypeOrderID
                          ,1 as ClaimLineNumber 
                          ,CONCAT("FTR","\t",FileRecordCount) as ColumnCombined
                         FROM (
                                 SELECT
                                   MAX(ClaimRankID)+1 as ClaimRankID
                                   --MAX(REGEXP_EXTRACT(_c1,"\\d+",0)) as ClaimNumber
                                   --MAX(REGEXP_REPLACE(_c1,"[a-zA-Z]","")) as ClaimNumber
                                   ,COUNT(*) as FileRecordCount
                                 FROM AVALON_HPCLAIM_SPLITS
                               )cnt
                      ) A
                ) B 
        ORDER BY ClaimRankID, ORDER_ID
    """).createOrReplaceTempView("CLAIM_TRAILER_VIEW_COMBINED")
    
    spark.sql("""
        SELECT ColumnCombined
        FROM CLAIM_TRAILER_VIEW_COMBINED
    """).coalesce(1).write.options(header='False', delimiter='/t', lineSep="\r\n").mode("overwrite").text("abfss://dvu@dlsoipdimaintest2.dfs.core.windows.net/Data/ktran_test/molina/claims/")
    
    delete_rename_file()
    
    