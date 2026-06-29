// Databricks notebook source
case class casFile(src: String, dest: String, origName: String)

val fileListOrig = dbutils.fs.ls("abfss://humanapdi@dlsoipdimaintest2.dfs.core.windows.net/cas-postpay-claim-avalon/200_20230404_A_Official_6MonthVersion/raw")

val fileList= (for(f <- fileListOrig) yield (casFile(f.path, "abfss://humanapdi@dlsoipdimaintest2.dfs.core.windows.net/cas-postpay-claim-avalon/" + f.name.replace("Humana_CAS_HistClaims_PRD_", "").substring(0,8) + "/raw/", f.name)))

for(file <- fileList) 
{
  println("Moving: " + file.src + "\n    To: " + file.dest + "\n" + "  Name: " + file.origName + "\n")
  dbutils.fs.cp(file.src, file.dest + file.origName)
}

// COMMAND ----------

