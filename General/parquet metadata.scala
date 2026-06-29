// Databricks notebook source
val df = Seq(("a", "b", "c")).toDF("a", "b", "c")

// COMMAND ----------

import org.apache.hadoop.fs.Path
//import org.apache.parquet.format.converter.ParquetMetadataConverter
import org.apache.parquet.hadoop.metadata.ParquetMetadata
import org.apache.parquet.hadoop.ParquetFileWriter
df.write.parquet("dbfs:/mnt/dvu/temp/test2.parquet")

val customMetadata = Map("oipdiSchema" -> "4.1")
val outputPath = new Path("dbfs:/mnt/dvu/temp/test.parquet")
val metadataConverter = new ParquetMetadata()

val metadata = metadataConverter.toParquetMetadata(df.schema, customMetadata.asJava)
ParquetFileWriter.writeMetadataFile(spark.sessionState.newHadoopConf(), outputPath, metadata)

// COMMAND ----------

import org.apache.hadoop.fs.Path
import org.apache.parquet.hadoop.metadata._
import org.apache.parquet.hadoop.ParquetFileWriter

val newdf = spark.read.parquet("dbfs:/mnt/dvu/temp/test.parquet")


// COMMAND ----------

import scala.collection.JavaConverters.{collectionAsScalaIterableConverter, mapAsScalaMapConverter}

import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.hadoop.conf.Configuration

val conf = spark.sparkContext.hadoopConfiguration

def getFooters(conf: Configuration, path: String) = {
  val fs = FileSystem.get(conf)
  val footers = ParquetFileReader.readAllFootersInParallel(conf, fs.getFileStatus(new Path(path)))
  footers
}

def getFileMetadata(conf: Configuration, path: String) = {
  getFooters(conf, path)
    .asScala.map(_.getParquetMetadata.getFileMetaData.getKeyValueMetaData.asScala)
}

getFileMetadata(conf, "dbfs:/mnt/dvu/temp/test.parquet").headOption

// COMMAND ----------

