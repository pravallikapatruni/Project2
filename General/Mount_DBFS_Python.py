# Databricks notebook source
configs = {"fs.azure.account.auth.type": "OAuth",
          "fs.azure.account.oauth.provider.type": "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider",
          "fs.azure.account.oauth2.client.id": "e582cede-0cc2-4748-856e-0e5437851a64",
          "fs.azure.account.oauth2.client.secret": dbutils.secrets.get(scope="keyvault-managed",key="oipdipipeline-dbw-sc"),
          "fs.azure.account.oauth2.client.endpoint": "https://login.microsoftonline.com/db05faca-c82a-4b9d-b9c5-0f64b6755421/oauth2/token"}

# Optionally, you can add <directory-name> to the source URI of your mount point.
dbutils.fs.mount(
  source = "abfss://dep@dlsoipdimaintest2.dfs.core.windows.net/",
  mount_point = "/mnt/dep",
  extra_configs = configs)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DROP TABLE hive_metastore.ucare_member_mastering.ucare_mastered_fhir_history;
# MAGIC DROP TABLE hive_metastore.ucare_member_mastering.1234567890_1_member_ingest;
# MAGIC DROP DATABASE ucare_member_mastering;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC FROM hive_metastore.ucare_member_mastering.1234567890_1_member_ingest