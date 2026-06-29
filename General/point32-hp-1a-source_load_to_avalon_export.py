# Databricks notebook source
# MAGIC %md
# MAGIC #Point32 - Harvard Pilgrim
# MAGIC Data load and Avalon export

# COMMAND ----------

# MAGIC %md
# MAGIC ##Data Load

# COMMAND ----------

# MAGIC %md
# MAGIC ###Import Libraries/Packages

# COMMAND ----------

# DBTITLE 1,Import useful libraries/functions that are needed for the developed code
from zipfile import ZipFile #for manipulating Zip files
import re #for text manipulation
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DecimalType, DoubleType #for defining schemas with these types
from pyspark.sql.functions import lit #import function for adding constant or literal to a dataframe
from datetime import datetime #for using datetime functions
#from datetime import datetime

# COMMAND ----------

# MAGIC %md
# MAGIC ###Define Widgets
# MAGIC - claimRunFlag: use Y/N to determine if Claim data will be loaded
# MAGIC - memberRunFlag: use Y/N to determine if Claim data will be loaded
# MAGIC - providerRunFlag: use Y/N to determine if Claim data will be loaded

# COMMAND ----------

# DBTITLE 1,Define widgets and put into variables
#control what sections of code are run
dbutils.widgets.text("claimRunFlag","N")
dbutils.widgets.text("memberRunFlag","N")
dbutils.widgets.text("providerRunFlag","N")

claimRunFlag = dbutils.widgets.get("claimRunFlag")
print(f"claimRunFlag = {claimRunFlag}")
memberRunFlag = dbutils.widgets.get("memberRunFlag")
print(f"memberRunFlag = {memberRunFlag}")
providerRunFlag = dbutils.widgets.get("providerRunFlag")
print(f"providerRunFlag = {providerRunFlag}")

dbutils.widgets.text("exportFlag","N")
exportFlag = dbutils.widgets.get("exportFlag")
print(f"exportFlag = {exportFlag}")

# COMMAND ----------

# MAGIC %md
# MAGIC ###Define Functions
# MAGIC - get_file_list(directory path,file_type) - recursive, gets file list given a file path and file type
# MAGIC - copy_or_move_files_with_prefix(list_of_files_to_move,to_loc,oprtn,file_prefix) - copy/move file(s) given a list of files, where to move, copy or move (cp/mv), and prefix
# MAGIC - formatDates(files,file_prefix) - format Date as specified in function, given a file and file prefix. This function needs adjusting on a per-project basis.
# MAGIC - load_file_to_sql_table(input_file,sql_table,input_schema) - loads data from a file and puts it into a sql table, given a file, sql table name, and schema definition. Also, adds formatted date to data.
# MAGIC - extract_name_move_load_zip_files(files_to_unzip,file_prefix,prefix_to_give,extractFlag,extractFilename,extractTo,sql_table_name,schema) - runs some of the above functions but first extracts files from zipped folders.

# COMMAND ----------

# DBTITLE 1,Define function get_file_list
#Gets all files under a directory_path location (of a specific type). Recursive, goes through subfolders.
def get_file_list(directory_path,file_type):
    file_list = [] #start blank array
    files_to_treat = dbutils.fs.ls(directory_path) #find paths/files under initial directory provided
    print(f"files to treat = {files_to_treat}")
    display(files_to_treat) #display paths/files under initial directory provided
    while files_to_treat: #start iterating through files_to_treat
        path = files_to_treat.pop(0).path #put path component of files_to_treat into new variable and remove that line from files_to_treat
        print(f"path about to be processed: {path}")
        if path.endswith('/'):
            files_to_treat += dbutils.fs.ls(path) #if path ended with a / (indicating a folder is there) then add list of files under that folder to files_to_treat. This updates list in while loop
            print(f"files_to_treat list updated to: {files_to_treat}")
        elif path.endswith(f"{file_type}"):
            file_list.append(path) #add path to array if it ended with the desired file_type
            print(f"path added to file_list list: {path}")
    return file_list

# COMMAND ----------

# DBTITLE 1,Define function copy_or_move_files_with_prefix
#Copies/Moves files from one place to another where the files affected have a specified prefix
def copy_or_move_files_with_prefix(list_of_files_to_move,to_loc,oprtn,file_prefix):
    for files in list_of_files_to_move:
        print(f"path with file to be moved/copied: {files}")
        
        filenameStartPosition = files.find(file_prefix)
        #print(filenameStartPosition)
        
        if filenameStartPosition == -1:
            print(f"file_prefix = {file_prefix} was not found in path {files}.")
        else:
            print(f"file_prefix = {file_prefix} was found in path: {files}.")
            
            filepath_beginning = files[0:filenameStartPosition]
            #print(f"filepath_beginning is {filepath_beginning}")
            filename = files[filenameStartPosition:]
            #print(f"filename is: {filename}")

            if oprtn == "cp":
                print(f"attempting copy from {filepath_beginning}{filename} to {to_loc}{filename}")
                dbutils.fs.cp(f"{filepath_beginning}{filename}",f"{to_loc}{filename}")
            elif oprtn == "mv":
                print(f"attempting move from {filepath_beginning}{filename} to {to_loc}{filename}")
                dbutils.fs.mv(f"{filepath_beginning}{filename}",f"{to_loc}{filename}")
            else:
                print("no valid operation was specified")

# COMMAND ----------

# DBTITLE 1,Define function formatDates - user might need to modify to get desired date. Uses file_prefix to determine position of date
#Format dates from whatever format they may appear in received files and put them in YYYYMMDD number format.
#This function is called from within another one, so no loop mechanism is present here.
def formatDates(files,file_prefix):
    filenameStartPosition = files.find(file_prefix) #determine position where file_prefix starts in path, should match beginning of the file name (per the definition of a prefix)
    #print(f"filenameStartPosition = {filenameStartPosition}")

    filename = files[filenameStartPosition:] #define filename as the part of the path found after where the file_prefix was found (per the definition of a prefix))
    #print(f"filename is {filename}")     
            
    filePrefixLength = len(file_prefix) #determine length of file_prefix, helps with determining date position in reference
    #print(f"filePrefixLength = {filePrefixLength}")
    
    if file_prefix == "extr_optaud_claim_": #example member file name: extr_optaud_claim_2021-01-12.zip
        #Manually look at file names to determine position of dates and number of characters after the prefix.
        #Positions start at 0, lengths start at 1: don't need to subtract 1 to avoid getting last character of prefix
        yearEndPosition = filePrefixLength + 4
        monthEndPosition = yearEndPosition + 3
        dayEndPosition = monthEndPosition + 3
    
        #year,month,day end positions found above, start positions altered below in first part of substring manipulation below
        fileYear = filename[filePrefixLength:yearEndPosition]
        #print(fileYear)
        fileMonth = filename[yearEndPosition + 1:monthEndPosition] #added 1 to start position to not catch the - after the year
        #print(fileMonth)
        fileDay = filename[monthEndPosition + 1:dayEndPosition] #added 1 to start position to not catch the - after the month
        #print(fileDay)

    if file_prefix == "extr_optaud_member_" or file_prefix == "extr_optaud_provider_": #example member file name: extr_optaud_member_20210112.zip
        #Manually look at file names to determine position of dates and number of characters after the prefix.
        #Positions start at 0, lengths start at 1: don't need to subtract 1 to avoid getting last character of prefix
        yearEndPosition = filePrefixLength + 4
        monthEndPosition = yearEndPosition + 2
        dayEndPosition = monthEndPosition + 2

        #year,month,day end positions found above, start positions altered below in first part of substring manipulation below
        fileYear = filename[filePrefixLength:yearEndPosition]
        #print(f"fileYear = {fileYear}")
        fileMonth = filename[yearEndPosition:monthEndPosition]
        #print(f"fileMonth = {fileMonth}")
        fileDay = filename[monthEndPosition:dayEndPosition]
        #print(f"fileDay = {fileDay}")
        
    global dateFormatted #making this variable a global variable. Need to be able to reach it from within another function
    dateFormatted = fileYear + fileMonth + fileDay
    print(f"dateFormatted = {dateFormatted}")

    return dateFormatted

# COMMAND ----------

# DBTITLE 1,Define function load_file_to_sql_table
#Load file data into a dataframe and add file_date information. Then, load into a SQL table
#This function is called from within another one, so no loop mechanism is present here.
def load_file_to_sql_table(input_file,sql_table,input_schema):
    #define name for temporary table based on destination name and date of file found in formatDates function
    tmp_sql_table = sql_table + "_" + dateFormatted
    print(f"loading file {input_file} to {sql_table} using {tmp_sql_table} as intermediary step")
    
    #load data from a file into a dataframe, using a pre-defined schema for headers.
    file_data = (spark.read
    .format("csv")
    .option("header", "false")
    .option("delimiter","|")
    .option("inferSchema", "false")
    .schema(input_schema)
    .load(input_file)
    )
    
    #pre-defined schema has file_date added as extra column, so it is blank in above step. This step fills the blank file_date column with the dateFormatted global variable.
    file_data = file_data.withColumn('file_date', lit(dateFormatted)) #fill file_date column with dateFormatted (global variable set earlier)
    print("added file_date information")
    #preview of dataframe with file data in it, should see populated file_date column at the end
    #display(file_data)
    

    #drop temporary table if it already exists from a previous run.
    #spark.sql(""" DROP TABLE IF EXISTS {tmp_tbl} """.format(tmp_tbl = tmp_sql_table))
    #print("dropped temp table if it already existed, before copy to permanent dataset")
    ##create temporary SQL table from file_data dataframe
    #file_data.write.saveAsTable(tmp_sql_table)
    #print("created temp table for copy to permanent dataset")
    
    file_data.write.mode("overwrite").format("delta").saveAsTable(f"{tmp_sql_table}")
    print(f"created temp table {tmp_sql_table} for copy to permanent dataset")
    
    try:
        #Delete from permanent SQL table based on file_date found in temporary SQL table, then insert back into permanent SQL table. This is done instead of an append because append can produce duplicates
        print("attempting copy of data from temporary dataset to permanent dataset")
        spark.sql(f" DELETE FROM {sql_table} WHERE file_date IN (SELECT DISTINCT file_date from {tmp_sql_table}) ")
        print("delete step succeeded")
        spark.sql(f" INSERT INTO {sql_table} SELECT * FROM {tmp_sql_table} ")
        print("insert step succeeded")
        print(f"{sql_table} already existed. Deleted records with relevant file_dates before re-inserting from {tmp_sql_table}")
    except:
        print("attempting creation of permanent dataset, maybe it didn't already exist")
        file_data.write.saveAsTable(sql_table) #creating sql_table from dataframe in the event it does not exist for delete/insert step above to work. Future loops should use the delete/insert statements.
        print(f"{sql_table} did not exist. Created it from file_data dataframe")

    #drop temporary table after this run, cleans up workspace.
    #spark.sql(""" DROP TABLE IF EXISTS {tmp_tbl} """.format(tmp_tbl = tmp_sql_table))
    spark.sql(f" DROP TABLE IF EXISTS {tmp_sql_table} ")
    print("dropped temp table if it already existed, after copy to permanent dataset")

# COMMAND ----------

# DBTITLE 1,Define function extract_name_move_zip_files
#Extract content from zip files and moves them to desired location with a new file name (old prefix needed for formatDates function called)
def extract_name_move_load_zip_files(files_to_unzip,file_prefix,prefix_to_give,extractFlag,extractFilename,extractTo,sql_table_name,schema):
    for files in files_to_unzip:
        
        #call formatDates function defined earlier
        formatDates(files,file_prefix)

        #define new filename for use when copying/moving
        newFilename = f"{prefix_to_give}{dateFormatted}.txt"
        #print(f"newFilename is: {newFilename}")
        
        if extractFlag == "Y":
            print(f"path for zip file to be extracted: {files}")
            with ZipFile(files) as zipObj:
                #print(f"zipObj = {zipObj}")
                zipObj.extractall() #default extract location is "file:/databricks/driver/" (?)
                print(f"Extraction complete for {files}")
                #mv (move) or cp (copy) from default extract location to desired location
                dbutils.fs.mv(f"file:/databricks/driver/{extractFilename}",f"{extractTo}{newFilename}", True)
                print(f"Extracted file copied to {extractTo}{newFilename}")
            #call load_file_to_sql_table function defined earlier
            load_file_to_sql_table(extractTo + newFilename,sql_table_name,schema)
        else:
            print("extractFlag not set to Y, skipping extraction of zip files and load of extracted data")       

# COMMAND ----------

# MAGIC %md
# MAGIC ###Define Schemas
# MAGIC Define a schema for each of claim, member, and provider data

# COMMAND ----------

# DBTITLE 1,Define schemas for use when loading data from files into SQL tables
#Define schemas to apply to data from files, make sure the column order matches the order in which data is supplied in the files
claim_schema = StructType([
StructField("claim_nbr" ,StringType(),True), 
StructField("claim_line_nbr" ,StringType(),True), 
StructField("adjudication_nbr" ,StringType(),True), 
StructField("claim_version_nbr" ,StringType(),True), 
StructField("source_system_cd" ,StringType(),True), 
StructField("member_id" ,StringType(),True), 
StructField("affiliated_provider_id" ,StringType(),True), 
StructField("patient_acct_nbr" ,StringType(),True), 
StructField("claim_bill_type_cd" ,StringType(),True), 
StructField("icd_version_cd" ,StringType(),True), 
StructField("diag_cd_1" ,StringType(),True), 
StructField("poa_flag_1" ,StringType(),True), 
StructField("diag_cd_2" ,StringType(),True), 
StructField("poa_flag_2" ,StringType(),True), 
StructField("diag_cd_3" ,StringType(),True), 
StructField("poa_flag_3" ,StringType(),True), 
StructField("diag_cd_4" ,StringType(),True), 
StructField("poa_flag_4" ,StringType(),True), 
StructField("diag_cd_5" ,StringType(),True), 
StructField("poa_flag_5" ,StringType(),True), 
StructField("diag_cd_6" ,StringType(),True), 
StructField("poa_flag_6" ,StringType(),True), 
StructField("diag_cd_7" ,StringType(),True), 
StructField("poa_flag_7" ,StringType(),True), 
StructField("diag_cd_8" ,StringType(),True), 
StructField("poa_flag_8" ,StringType(),True), 
StructField("diag_cd_9" ,StringType(),True), 
StructField("poa_flag_9" ,StringType(),True), 
StructField("diag_cd_10" ,StringType(),True), 
StructField("poa_flag_10" ,StringType(),True), 
StructField("icd_proc_cd_1" ,StringType(),True), 
StructField("icd_proc_cd_2" ,StringType(),True), 
StructField("icd_proc_cd_3" ,StringType(),True), 
StructField("icd_proc_cd_4" ,StringType(),True), 
StructField("icd_proc_cd_5" ,StringType(),True), 
StructField("icd_proc_cd_6" ,StringType(),True), 
StructField("billed_drg_method_cd" ,StringType(),True), 
StructField("drg_version_cd" ,StringType(),True), 
StructField("drg_cd" ,StringType(),True), 
StructField("discharge_sts_cd" ,StringType(),True), 
StructField("claim_line_srvc_start_date" ,StringType(),True), 
StructField("claim_line_srvc_end_date" ,StringType(),True), 
StructField("diag_cd_line_1" ,StringType(),True), 
StructField("diag_cd_line_2" ,StringType(),True), 
StructField("service_category" ,StringType(),True), 
StructField("place_of_service_cd" ,StringType(),True), 
StructField("cpt_hcpc_cd" ,StringType(),True), 
StructField("allowed_hcpc_cd" ,StringType(),True), 
StructField("revenue_cd" ,StringType(),True), 
StructField("service_count" ,StringType(),True), 
StructField("medical_proc_unit_count" ,StringType(),True), 
StructField("tot_hospital_days" ,StringType(),True), 
StructField("proc_modifier_cd_1" ,StringType(),True), 
StructField("proc_modifier_cd_2" ,StringType(),True), 
StructField("paid_date" ,StringType(),True), 
StructField("actual_billed_charge_amt" ,StringType(),True), 
StructField("paid_amt" ,StringType(),True), 
StructField("actual_allowed_amt" ,StringType(),True), 
StructField("tpp_amt" ,StringType(),True), 
StructField("actual_copay_amt" ,StringType(),True), 
StructField("actual_coinsurance_amt" ,StringType(),True), 
StructField("actual_deductible_amt" ,StringType(),True), 
StructField("actual_denied_amt" ,StringType(),True), 
StructField("actual_discount_amt" ,StringType(),True), 
StructField("actual_fee_amt" ,StringType(),True), 
StructField("allowed_explanation_cd_01" ,StringType(),True), 
StructField("allowed_explanation_cd_02" ,StringType(),True), 
StructField("allowed_explanation_cd_03" ,StringType(),True), 
StructField("allowed_explanation_cd_04" ,StringType(),True), 
StructField("allowed_explanation_cd_05" ,StringType(),True), 
StructField("allowed_explanation_cd_06" ,StringType(),True), 
StructField("pay_to_cd" ,StringType(),True), 
StructField("prior_auth_nbr" ,StringType(),True), 
StructField("payment_status_ind" ,StringType(),True), 
StructField("paid_util_stat_ind" ,StringType(),True), 
StructField("claim_srvc_line_resltn_cd" ,StringType(),True), 
StructField("fee_schdule_id" ,StringType(),True), 
StructField("claim_reimbursement_method_cd" ,StringType(),True), 
StructField("local_care_unit_cd" ,StringType(),True), 
StructField("care_sub_unit_cd" ,StringType(),True), 
StructField("referral_provider_id" ,StringType(),True), 
StructField("source_client_id" ,StringType(),True), 
StructField("adjudication_date" ,StringType(),True), 
StructField("final_drg" ,StringType(),True), 
StructField("priced_drg_method_cd" ,StringType(),True), 
StructField("drg_version_cd_2" ,StringType(),True), #Originally a duplicate field called drg_version_cd, altered name slightly
StructField("check_nbr" ,StringType(),True), 
StructField("claim_line_ndc" ,StringType(),True), 
StructField("medical_windchill_id" ,StringType(),True), 
StructField("source_format_cd" ,StringType(),True), 
StructField("claim_sub_format_type" ,StringType(),True), 
StructField("claim_replacement_ind" ,StringType(),True), 
StructField("inflator_value" ,StringType(),True), 
StructField("proc_modifier_cd_3" ,StringType(),True), 
StructField("diag_cd_11" ,StringType(),True), 
StructField("diag_cd_12" ,StringType(),True), 
StructField("diag_cd_13" ,StringType(),True), 
StructField("diag_cd_14" ,StringType(),True), 
StructField("diag_cd_15" ,StringType(),True), 
StructField("diag_cd_16" ,StringType(),True), 
StructField("diag_cd_17" ,StringType(),True), 
StructField("diag_cd_18" ,StringType(),True), 
StructField("diag_cd_19" ,StringType(),True), 
StructField("diag_cd_20" ,StringType(),True), 
StructField("diag_cd_21" ,StringType(),True), 
StructField("diag_cd_22" ,StringType(),True), 
StructField("diag_cd_23" ,StringType(),True), 
StructField("diag_cd_24" ,StringType(),True), 
StructField("diag_cd_25" ,StringType(),True), 
StructField("diag_cd_26" ,StringType(),True), 
StructField("diag_cd_27" ,StringType(),True), 
StructField("diag_cd_28" ,StringType(),True), 
StructField("diag_cd_29" ,StringType(),True), 
StructField("diag_cd_30" ,StringType(),True), 
StructField("diag_cd_31" ,StringType(),True), 
StructField("diag_cd_32" ,StringType(),True), 
StructField("diag_cd_33" ,StringType(),True), 
StructField("diag_cd_34" ,StringType(),True), 
StructField("diag_cd_35" ,StringType(),True), 
StructField("diag_cd_36" ,StringType(),True), 
StructField("diag_cd_37" ,StringType(),True), 
StructField("diag_cd_38" ,StringType(),True), 
StructField("diag_cd_39" ,StringType(),True), 
StructField("poa_flag_11" ,StringType(),True), 
StructField("poa_flag_12" ,StringType(),True), 
StructField("poa_flag_13" ,StringType(),True), 
StructField("poa_flag_14" ,StringType(),True), 
StructField("poa_flag_15" ,StringType(),True), 
StructField("poa_flag_16" ,StringType(),True), 
StructField("poa_flag_17" ,StringType(),True), 
StructField("poa_flag_18" ,StringType(),True), 
StructField("poa_flag_19" ,StringType(),True), 
StructField("poa_flag_20" ,StringType(),True), 
StructField("poa_flag_21" ,StringType(),True), 
StructField("poa_flag_22" ,StringType(),True), 
StructField("poa_flag_23" ,StringType(),True), 
StructField("poa_flag_24" ,StringType(),True), 
StructField("poa_flag_25" ,StringType(),True), 
StructField("poa_flag_26" ,StringType(),True), 
StructField("poa_flag_27" ,StringType(),True), 
StructField("poa_flag_28" ,StringType(),True), 
StructField("poa_flag_29" ,StringType(),True), 
StructField("poa_flag_30" ,StringType(),True), 
StructField("poa_flag_31" ,StringType(),True), 
StructField("poa_flag_32" ,StringType(),True), 
StructField("poa_flag_33" ,StringType(),True), 
StructField("poa_flag_34" ,StringType(),True), 
StructField("poa_flag_35" ,StringType(),True), 
StructField("poa_flag_36" ,StringType(),True), 
StructField("poa_flag_37" ,StringType(),True), 
StructField("poa_flag_38" ,StringType(),True), 
StructField("poa_flag_39" ,StringType(),True), 
StructField("icd_proc_cd_7" ,StringType(),True), 
StructField("icd_proc_cd_8" ,StringType(),True), 
StructField("icd_proc_cd_9" ,StringType(),True), 
StructField("icd_proc_cd_10" ,StringType(),True), 
StructField("icd_proc_cd_11" ,StringType(),True), 
StructField("icd_proc_cd_12" ,StringType(),True), 
StructField("icd_proc_cd_13" ,StringType(),True), 
StructField("icd_proc_cd_14" ,StringType(),True), 
StructField("icd_proc_cd_15" ,StringType(),True), 
StructField("icd_proc_cd_16" ,StringType(),True), 
StructField("icd_proc_cd_17" ,StringType(),True), 
StructField("icd_proc_cd_18" ,StringType(),True), 
StructField("icd_proc_cd_19" ,StringType(),True), 
StructField("icd_proc_cd_20" ,StringType(),True), 
StructField("icd_proc_cd_21" ,StringType(),True), 
StructField("icd_proc_cd_22" ,StringType(),True), 
StructField("icd_proc_cd_23" ,StringType(),True), 
StructField("icd_proc_cd_24" ,StringType(),True), 
StructField("icd_proc_cd_25" ,StringType(),True), 
StructField("icd_proc_cd_26" ,StringType(),True), 
StructField("edi_claim_status_cd_1" ,StringType(),True), 
StructField("edi_claim_status_category_cd_1" ,StringType(),True), 
StructField("edi_claim_status_cd_2" ,StringType(),True), 
StructField("edi_claim_status_category_cd_2" ,StringType(),True), 
StructField("edi_claim_status_cd_3" ,StringType(),True), 
StructField("edi_claim_status_category_cd_3" ,StringType(),True), 
StructField("edi_claim_status_cd_4" ,StringType(),True), 
StructField("edi_claim_status_category_cd_4" ,StringType(),True), 
StructField("edi_claim_status_cd_5" ,StringType(),True), 
StructField("edi_claim_status_category_cd_5" ,StringType(),True), 
StructField("edi_claim_status_cd_6" ,StringType(),True), 
StructField("edi_claim_status_category_cd_6" ,StringType(),True), 
StructField("proc_modifier_cd_4" ,StringType(),True), 
StructField("claim_encounter_flag" ,StringType(),True), 
StructField("attending_provider_nbr" ,StringType(),True), 
StructField("admit_date" ,StringType(),True), 
StructField("discharge_date" ,StringType(),True), 
StructField("number_of_hospital_days_approved" ,StringType(),True), 
StructField("number_of_non_covered_days" ,StringType(),True), 
StructField("ORIG_HPHC_CL_NBR" ,StringType(),True), 
StructField("payer_bypass_code" ,StringType(),True),
StructField("file_date" ,StringType(),True), #not in files, but is in mapping document. Originally between ORIG_HPHC_CL_NBR and payer_bypass_code but moved to end to populate with python statement later.
StructField("exclude_reasons" ,StringType(),True) #not in files. Added to load process because insert statement was failing. "target table has 195 columns but insert table has 194"
])

member_schema = StructType([
StructField("member_id" ,StringType(),True), 
StructField("member_first_name" ,StringType(),True), 
StructField("member_last_name" ,StringType(),True), 
StructField("member_middle_initial" ,StringType(),True), 
StructField("member_gender" ,StringType(),True), 
StructField("member_birth_dt" ,StringType(),True), 
StructField("member_ssn" ,StringType(),True), 
StructField("member_adrs_line_1" ,StringType(),True), 
StructField("member_adrs_line_2" ,StringType(),True), 
StructField("member_city" ,StringType(),True), 
StructField("member_state" ,StringType(),True), 
StructField("member_zip" ,StringType(),True), 
StructField("division_nbr" ,StringType(),True), 
StructField("division_name" ,StringType(),True), 
StructField("member_coverage_effect_dt" ,StringType(),True), 
StructField("member_coverage_end_dt" ,StringType(),True), 
StructField("member_relationship_cd" ,StringType(),True), 
StructField("business_unit_cd" ,StringType(),True), 
StructField("carrier_id" ,StringType(),True), 
StructField("product_cd" ,StringType(),True), 
StructField("subscriber_id" ,StringType(),True), 
StructField("pcp_id" ,StringType(),True), 
StructField("medicare_id" ,StringType(),True), 
StructField("eligibility_rsn_cd" ,StringType(),True), 
StructField("member_date_of_death" ,StringType(),True), 
StructField("client_source_id" ,StringType(),True), 
StructField("product_cf_cd" ,StringType(),True), 
StructField("medical_windchill_id" ,StringType(),True), 
StructField("contract_type_cd" ,StringType(),True), 
StructField("rx_rider_cd" ,StringType(),True), 
StructField("group_size" ,StringType(),True), 
StructField("hc_id" ,StringType(),True), 
StructField("member_line_of_business_plan_cd" ,StringType(),True), 
StructField("member_group_plan_cd" ,StringType(),True), 
StructField("patient_acct_nbr" ,StringType(),True), 
StructField("group_number" ,StringType(),True), 
StructField("product_type_cd" ,StringType(),True),
StructField("file_date" ,StringType(),True) #not in files. Added to end to populate with python statement later.
])

provider_schema = StructType([
StructField("affiliated_provider_id" ,StringType(),True), 
StructField("provider_first_name" ,StringType(),True), 
StructField("provider_last_name" ,StringType(),True), 
StructField("provider_practice_address_1" ,StringType(),True), 
StructField("provider_practice_address_2" ,StringType(),True), 
StructField("provider_practice_city" ,StringType(),True), 
StructField("provider_practice_state" ,StringType(),True), 
StructField("provider_practice_postal_code" ,StringType(),True), 
StructField("contract_effect_dt" ,StringType(),True), 
StructField("contract_end_dt" ,StringType(),True), 
StructField("contract_status_cd" ,StringType(),True), 
StructField("service_provider_tax_id" ,StringType(),True), 
StructField("provider_dea_nbr" ,StringType(),True), 
StructField("service_provider_npi" ,StringType(),True), 
StructField("provider_license_number" ,StringType(),True), 
StructField("payee_id" ,StringType(),True), 
StructField("provider_category_cd" ,StringType(),True), 
StructField("affiliation_spclty1" ,StringType(),True), 
StructField("speciality_cd1" ,StringType(),True), 
StructField("speciality_cd2" ,StringType(),True), 
StructField("speciality_cd3" ,StringType(),True), 
StructField("speciality_cd4" ,StringType(),True), 
StructField("speciality_cd5" ,StringType(),True), 
StructField("speciality_cd_6" ,StringType(),True), 
StructField("hatcode" ,StringType(),True), 
StructField("par_nonpar_indicator_cd" ,StringType(),True), 
StructField("exception_fee_cd" ,StringType(),True), 
StructField("payee_name" ,StringType(),True), 
StructField("provider_source_system" ,StringType(),True), 
StructField("provider_mailing_address_1" ,StringType(),True), 
StructField("provider_mailing_address_2" ,StringType(),True), 
StructField("provider_mailing_city" ,StringType(),True), 
StructField("provider_mailing_state" ,StringType(),True), 
StructField("provider_mailing_postal_code" ,StringType(),True), 
StructField("provider_org_full_name" ,StringType(),True), 
StructField("provider_function_cd" ,StringType(),True), 
StructField("ndm_provider_type" ,StringType(),True), 
StructField("ndm_provider_category" ,StringType(),True), 
StructField("ndm_provider_subcategory" ,StringType(),True), 
StructField("ndm_individualized_pv_nbr" ,StringType(),True), 
StructField("file_date" ,StringType(),True) #not in files. Added to end to populate with python statement later.
])

# COMMAND ----------

# MAGIC %md
# MAGIC ###Load Data
# MAGIC Load Claim, Member, and/or Provider data based on claimRunFlag, memberRunFlag, and providerRunFlag widgets

# COMMAND ----------

# DBTITLE 1,Call functions - comment provided next to each one
#Define zipped_file_list_all. List of files found at initial start path, can be separated by folder or not - the function used is recursive.
#function call - obtaining list of .zip files under this path. Will re-use for each claim/member/provider piece when using copy_or_move_files_with_prefix function
zipped_file_list_all = get_file_list("abfss://point32-hp@dlsoipdimaintest2.dfs.core.windows.net/data/weekly/",".zip")
#print(zipped_file_list_all)
    
if claimRunFlag == "Y":
    #first remove everything from destination directory
    dbutils.fs.rm("dbfs:/tmp/Point32-HP/zipped/claim/",True)
    #setting variables
    tmp_location = "/tmp/Point32-HP/zipped/claim/" #desired tmp location to move zipped files for later extraction
    operation = "cp" #can only be cp (copy) or mv (move)
    filePrefix = "extr_optaud_claim_" #file prefix to look for
    #function call. zipped_file_list_all defined earlier
    copy_or_move_files_with_prefix(zipped_file_list_all,tmp_location,operation,filePrefix) #copy zipped files to tmp_location based on prefix at beginning of file name

    #Define zipped_file_list - needs to refer to tmp location, where zipped files were moved for extraction. tmp_location defined earlier
    zipped_file_list = get_file_list(tmp_location,".zip")
    zipped_file_list = [sub.replace('dbfs:','/dbfs') for sub in zipped_file_list] #manipulate text in zipped_file_list to ensure proper locations are specified
    #print(zipped_file_list)
    #setting variables
    oldPrefix = "extr_optaud_claim_" #existing prefix on zipped files
    newPrefix = "Point32-HP_claim_" #desired prefix on extracted files
    extract = "Y" #Y or N
    extractName = oldPrefix[:-1] + ".txt" #name of existing file within zip file, not desired name of extract
    dropLocation = "abfss://point32-hp@dlsoipdimaintest2.dfs.core.windows.net/data/unzipped/claim/" #desired destination for final extract
    sqlTableName = "point32_hp.claim" #name of destination SQL table for data to be added to
    desiredSchema = claim_schema #schema to use for temporary intermediary tables made when loading
    #function call. claim_schema defined earlier
    extract_name_move_load_zip_files(zipped_file_list,oldPrefix,newPrefix,extract,extractName,dropLocation,sqlTableName,desiredSchema) #extract zip files, move and rename extract, load extract into sql table(s)
if memberRunFlag == "Y":
    #first remove everything from destination directory
    dbutils.fs.rm("dbfs:/tmp/Point32-HP/zipped/member/",True)
    #setting variables
    tmp_location = "/tmp/Point32-HP/zipped/member/" #desired tmp location to move zipped files for later extraction
    operation = "cp" #can only be cp (copy) or mv (move)
    filePrefix = "extr_optaud_member_" #file prefix to look for
    #function call. zipped_file_list_all defined earlier.
    copy_or_move_files_with_prefix(zipped_file_list_all,tmp_location,operation,filePrefix) #copy zipped files to tmp_location based on prefix at beginning of file name

    #Define zipped_file_list - needs to refer to tmp location, where zipped files were moved for extraction. tmp_location defined earlier
    zipped_file_list = get_file_list(tmp_location,".zip")
    zipped_file_list = [sub.replace('dbfs:','/dbfs') for sub in zipped_file_list] #manipulate text in zipped_file_list to ensure proper locations are specified
    #print(zipped_file_list)
    #setting variables
    oldPrefix = "extr_optaud_member_" #existing prefix on zipped files
    newPrefix = "Point32-HP_member_" #desired prefix on extracted files
    extract = "Y" #Y or N
    extractName = oldPrefix[:-1] + ".txt" #name of existing file within zip file, not desired name of extract
    dropLocation = "abfss://point32-hp@dlsoipdimaintest2.dfs.core.windows.net/data/unzipped/member/" #desired destination for final extract
    sqlTableName = "point32_hp.member" #name of destination SQL table
    desiredSchema = member_schema #schema to use for temporary intermediary tables made when loading
    #function call. member_schema defined earlier
    extract_name_move_load_zip_files(zipped_file_list,oldPrefix,newPrefix,extract,extractName,dropLocation,sqlTableName,desiredSchema) #extract zip files, move and rename extract, load extract into sql table(s)
if providerRunFlag == "Y":
    #first remove everything from destination directory
    dbutils.fs.rm("dbfs:/tmp/Point32-HP/zipped/provider/",True)
    #setting variables
    tmp_location = "dbfs:/tmp/Point32-HP/zipped/provider/" #desired tmp location to move zipped files for later extraction
    operation = "cp" #can only be cp (copy) or mv (move)
    filePrefix = "extr_optaud_provider_" #file prefix to look for
    #function call. zipped_file_list_all defined earlier.
    copy_or_move_files_with_prefix(zipped_file_list_all,tmp_location,operation,filePrefix) #copy zipped files to tmp_location based on prefix at beginning of file name

    #Define zipped_file_list - needs to refer to tmp location, where zipped files were moved for extraction. tmp_location defined earlier
    zipped_file_list = get_file_list(tmp_location,".zip")
    zipped_file_list = [sub.replace('dbfs:','/dbfs') for sub in zipped_file_list] #manipulate text in zipped_file_list to ensure proper locations are specified
    #print(zipped_file_list)
    #setting variables
    oldPrefix = "extr_optaud_provider_" #existing prefix on zipped files
    newPrefix = "Point32-HP_provider_" #desired prefix on extracted files
    extract = "Y" #Y or N
    extractName = oldPrefix[:-1] + ".txt" #name of existing file within zip file, not desired name of extract
    dropLocation = "abfss://point32-hp@dlsoipdimaintest2.dfs.core.windows.net/data/unzipped/provider/" #desired destination for final extract
    sqlTableName = "point32_hp.provider" #name of destination SQL table
    desiredSchema = provider_schema #schema to use for temporary intermediary tables made when loading
    #function call. provider_schema defined earlier
    extract_name_move_load_zip_files(zipped_file_list,oldPrefix,newPrefix,extract,extractName,dropLocation,sqlTableName,desiredSchema) #extract zip files, move and rename extract, load extract into sql table(s)

# COMMAND ----------

# MAGIC %md
# MAGIC ###Clean-up

# COMMAND ----------

#remove files from /tmp/Point32-HP/ location after run
dbutils.fs.rm("dbfs:/tmp/Point32-HP/",True)

# COMMAND ----------

#see recursive list of files in /tmp/ location. Shouldn't have claim/member/provider files as they should have been moved during processing
get_file_list("dbfs:/tmp/",".zip")

# COMMAND ----------

#see list of files in /databricks/driver/ location. Shouldn't have claim/member/provider files as they should have been moved during processing
driver_list = dbutils.fs.ls("file:/databricks/driver/")
display(driver_list)

# COMMAND ----------

# MAGIC %md
# MAGIC ##Run Transformation Notebook
# MAGIC If Run_Option = "All" then Chosen_File_Dates will be ignored (other choice for Run_Option is "Selection"). 
# MAGIC This notebook performs data transformations and tags records as exclusions if they meet certain criteria. Main output for the purposes of current notebook is point32_hp.avalon_claim_lines table.

# COMMAND ----------

# DBTITLE 1,Run validation notebook with adjustable parameters (feed into widgets on run notebook)
# MAGIC %run /Shared/Clients/Harvard-Plgrm-Point32/point32-hp-1b-transformation $Run_Option="All" $Chosen_File_Dates="20210105,20210112" $Reset_Exclusion_Tags="No"

# COMMAND ----------

# MAGIC %md
# MAGIC ##Assemble Avalon Data

# COMMAND ----------

# MAGIC %md
# MAGIC ###Create Temp Views
# MAGIC Create temporary views for CHD/CLN Lines

# COMMAND ----------

# DBTITLE 1,Create temporary view for CHD lines
# MAGIC %sql
# MAGIC --Column numbers come from position in Mapping file
# MAGIC create or replace temporary view HP_CHD_LINES as 
# MAGIC select distinct 
# MAGIC  'CHD' as c_1
# MAGIC ,Claim_Number as c_2
# MAGIC ,Claim_Submission_Type_Code as c_3
# MAGIC ,Claim_System_ID as c_4
# MAGIC ,Number_of_lines as c_5
# MAGIC ,Claim_From_Date_of_Service as c_6
# MAGIC ,Claim_To_Date_of_Service as c_7
# MAGIC ,Claim_Received_Date as c_8
# MAGIC ,Claim_Resolved_Date as c_9
# MAGIC ,Claim_Paid_Date as c_10
# MAGIC ,HP_Person_ID as c_11
# MAGIC ,Health_Plan_Group_Id as c_12
# MAGIC ,Health_Plan_Group_Name as c_13
# MAGIC ,ID_Card_Number as c_14
# MAGIC ,ID_Card_Member_Number as c_15
# MAGIC ,Patient_Control_Number as c_16
# MAGIC ,Valid_Patient_Indicator as c_17
# MAGIC ,Patient_First_Name as c_18
# MAGIC ,Patient_Last_Name as c_19
# MAGIC ,Patient_DOB as c_20
# MAGIC ,Patient_Gender as c_21
# MAGIC ,Patient_Postal_Code as c_22
# MAGIC ,ICD_Version_Qualifier as c_23
# MAGIC ,Institutional_Primary_Diagnosis_Code as c_24
# MAGIC ,Diagnosis_Code_1 as c_25
# MAGIC ,Diagnosis_Code_2 as c_26
# MAGIC ,Diagnosis_Code_3 as c_27
# MAGIC ,Diagnosis_Code_4 as c_28
# MAGIC ,Diagnosis_Code_5 as c_29
# MAGIC ,Diagnosis_Code_6 as c_30
# MAGIC ,Diagnosis_Code_7 as c_31
# MAGIC ,Diagnosis_Code_8 as c_32
# MAGIC ,Diagnosis_Code_9 as c_33
# MAGIC ,Diagnosis_Code_10 as c_34
# MAGIC ,Diagnosis_Code_11 as c_35
# MAGIC ,Diagnosis_Code_12 as c_36
# MAGIC ,Diagnosis_Code_13 as c_37
# MAGIC ,Diagnosis_Code_14 as c_38
# MAGIC ,Diagnosis_Code_15 as c_39
# MAGIC ,Diagnosis_Code_16 as c_40
# MAGIC ,Diagnosis_Code_17 as c_41
# MAGIC ,Diagnosis_Code_18 as c_42
# MAGIC ,Diagnosis_Code_19 as c_43
# MAGIC ,Diagnosis_Code_20 as c_44
# MAGIC ,Diagnosis_Code_21 as c_45
# MAGIC ,Diagnosis_Code_22 as c_46
# MAGIC ,Diagnosis_Code_23 as c_47
# MAGIC ,Diagnosis_Code_24 as c_48
# MAGIC ,Billing_Provider_Tax_ID as c_49
# MAGIC ,Billing_Provider_NPI as c_50
# MAGIC ,Primary_Care_Physician_Tax_ID as c_51
# MAGIC ,Primary_Care_Physician_NPI as c_52
# MAGIC ,Bill_Type as c_53
# MAGIC ,Blue_Card_Indicator as c_54
# MAGIC ,Predetermination_Indicator as c_55
# MAGIC ,Adjustment_Indicator as c_56
# MAGIC ,Previous_Claim_Number as c_57
# MAGIC ,MAX(Paid_Denied_Indicator) OVER (Partition BY Claim_Number ORDER BY Claim_Number) as c_58 --If any lines on the claim are paid, the claim is to be considered "paid"
# MAGIC ,Funding_Status_Code as c_59
# MAGIC ,Line_of_Business_Code as c_60
# MAGIC ,Line_of_Business_Description as c_61
# MAGIC ,Product_Type_Code as c_62
# MAGIC ,Product_Type_Description as c_63
# MAGIC ,Membership_Qualifier_Code as c_64
# MAGIC ,TPA_Indicator as c_65
# MAGIC ,TPA_Name as c_66
# MAGIC ,TPA_Client_Name as c_67
# MAGIC ,History_Evaluation_Indicator as c_68
# MAGIC ,Claim_Entered_Date as c_69
# MAGIC ,Claim_Frequency_Type_Code as c_70
# MAGIC ,Alternate_Health_Plan_Claim_Number as c_71
# MAGIC ,Alternate_Health_Plan_Previous_Claim_Number as c_72
# MAGIC ,Blue_Card_SCCF_Number as c_73
# MAGIC ,Billing_Provider_Internal_ID as c_74
# MAGIC ,Primary_Care_Physician_Internal_ID as c_75
# MAGIC ,Jurisdiction_State_Code as c_76
# MAGIC ,Plan_Reporting_Unit_1_Name as c_77
# MAGIC ,Plan_Reporting_Unit_2_Name as c_78
# MAGIC ,Plan_Reporting_Unit_3_Name as c_79
# MAGIC ,Claim_Header_UDF_1_Value as c_80
# MAGIC ,Attending_Provider_NPI as c_81
# MAGIC ,Attending_Provider_Internal_ID as c_82
# MAGIC from point32_hp.avalon_claim_lines; --generated from Efren's validation notebook
# MAGIC
# MAGIC select * from HP_CHD_LINES;

# COMMAND ----------

# DBTITLE 1,Create temporary view for CLN lines
# MAGIC %sql
# MAGIC --Column numbers come from position in Mapping file
# MAGIC create or replace temporary view HP_CLN_LINES as 
# MAGIC select
# MAGIC  'CLN' as c_1 --Record_Type exists in source table but is just an example
# MAGIC ,Claim_Number as c_2
# MAGIC ,Line_Number as c_3
# MAGIC ,Line_Item_Control_Number as c_4
# MAGIC ,Line_From_Date_of_Service as c_5
# MAGIC ,Line_To_Date_of_Service as c_6
# MAGIC ,HIPAA_Place_of_Service as c_7
# MAGIC ,Adjudicated_Procedure_Code as c_8
# MAGIC ,Adjudicated_Procedure_Code_Modifier_1 as c_9
# MAGIC ,Adjudicated_Procedure_Code_Modifier_2 as c_10
# MAGIC ,Adjudicated_Procedure_Code_Modifier_3 as c_11
# MAGIC ,Adjudicated_Procedure_Code_Modifier_4 as c_12
# MAGIC ,Billed_Procedure_Code as c_13
# MAGIC ,Billed_Procedure_Code_Modifier_1 as c_14
# MAGIC ,Billed_Procedure_Code_Modifier_2 as c_15
# MAGIC ,Billed_Procedure_Code_Modifier_3 as c_16
# MAGIC ,Billed_Procedure_Code_Modifier_4 as c_17
# MAGIC ,Paid_Units as c_18
# MAGIC ,Billed_Units as c_19
# MAGIC ,Revenue_Code as c_20
# MAGIC ,Rendering_Provider_Tax_ID as c_21
# MAGIC ,Rendering_Provider_NPI as c_22
# MAGIC ,Referring_Provider_Tax_ID as c_23
# MAGIC ,Referring_Provider_NPI as c_24
# MAGIC ,Diagnosis_Code_Pointer_1 as c_25
# MAGIC ,Diagnosis_Code_Pointer_2 as c_26
# MAGIC ,Diagnosis_Code_Pointer_3 as c_27
# MAGIC ,Diagnosis_Code_Pointer_4 as c_28
# MAGIC ,In_Network_Indicator as c_29
# MAGIC ,Paid_Denied_Indicator as c_30
# MAGIC ,Line_Status_Code as c_31
# MAGIC ,Line_Status_Description as c_32
# MAGIC ,Line_Charge_Amount as c_33
# MAGIC ,Paid_Amount as c_34
# MAGIC ,Allowed_Amount as c_35
# MAGIC ,Deductible_Amount as c_36
# MAGIC ,Copay_Amount as c_37
# MAGIC ,Coinsurance_Amount as c_38
# MAGIC ,Other_Patient_Responsibility_Amount as c_39
# MAGIC ,Line_Patient_Responsibility_Amount as c_40
# MAGIC ,CDHP_Paid_Amount as c_41
# MAGIC ,Payer_Initiated_Amount as c_42
# MAGIC ,Provider_Responsibility_Amount as c_43
# MAGIC ,Other_Responsibility_Amount as c_44
# MAGIC ,COB_Benefits_Amount as c_45
# MAGIC ,COB_Indicator as c_46
# MAGIC ,Prior_Authorization_Number as c_47
# MAGIC ,Capitation_Indicator as c_48
# MAGIC ,CLIA_Number as c_49
# MAGIC ,Remittance_Advice_Remark_Code_1 as c_50
# MAGIC ,Remittance_Advice_Remark_Code_2 as c_51
# MAGIC ,Remittance_Advice_Remark_Code_3 as c_52
# MAGIC ,Remittance_Advice_Remark_Code_4 as c_53
# MAGIC ,Remittance_Advice_Remark_Code_5 as c_54
# MAGIC ,Claim_Adjustment_Group_Code_01 as c_55
# MAGIC ,Claim_Adjustment_Reason_Code_01 as c_56
# MAGIC ,Claim_Adjustment_Group_Code_02 as c_57
# MAGIC ,Claim_Adjustment_Reason_Code_02 as c_58
# MAGIC ,Claim_Adjustment_Group_Code_03 as c_59
# MAGIC ,Claim_Adjustment_Reason_Code_03 as c_60
# MAGIC ,Claim_Adjustment_Group_Code_04 as c_61
# MAGIC ,Claim_Adjustment_Reason_Code_04 as c_62
# MAGIC ,Claim_Adjustment_Group_Code_05 as c_63
# MAGIC ,Claim_Adjustment_Reason_Code_05 as c_64
# MAGIC ,Claim_Adjustment_Group_Code_06 as c_65
# MAGIC ,Claim_Adjustment_Reason_Code_06 as c_66
# MAGIC ,Claim_Adjustment_Group_Code_07 as c_67
# MAGIC ,Claim_Adjustment_Reason_Code_07 as c_68
# MAGIC ,Claim_Adjustment_Group_Code_08 as c_69
# MAGIC ,Claim_Adjustment_Reason_Code_08 as c_70
# MAGIC ,Claim_Adjustment_Group_Code_09 as c_71
# MAGIC ,Claim_Adjustment_Reason_Code_09 as c_72
# MAGIC ,Claim_Adjustment_Group_Code_10 as c_73
# MAGIC ,Claim_Adjustment_Reason_Code_10 as c_74
# MAGIC ,Rendering_Provider_Affiliate_Indicator as c_75
# MAGIC ,Z_Code as c_76
# MAGIC ,Rendering_Provider_Internal_ID as c_77
# MAGIC ,Referring_Provider_Internal_ID as c_78
# MAGIC ,Claim_Line_UDF_1_Value as c_79 --last line of CLN columns normally, adding more below to match number of CHD lines
# MAGIC --,'' as c_80
# MAGIC --,'' as c_81
# MAGIC --,'' as c_82
# MAGIC --from point32_hp.CLN_DATA; no longer needed with Efren's notebook/code?
# MAGIC from point32_hp.avalon_claim_lines; --generated from Efren's validation notebook
# MAGIC
# MAGIC select * from HP_CLN_LINES;

# COMMAND ----------

# MAGIC %md
# MAGIC ###Create Avalon Staging
# MAGIC Create/Replace Avalon staging table for claim header/line (CHD/CLN) lines and file header/footer lines (FHD/FTR)

# COMMAND ----------

# DBTITLE 1,Combine FHD, CHD, CLN, and FTR lines into new table
# MAGIC %sql
# MAGIC create or replace table point32_hp.avalon_staging as
# MAGIC select * from 
# MAGIC --union together all information in sub-query. Headers and footers are created here as well.
# MAGIC (
# MAGIC   select c_1, c_2, c_3, concat_ws('\t',*) as all_columns from HP_CHD_LINES
# MAGIC   union
# MAGIC --   select 'FHD','','',concat_ws("\t",'FHD',(select distinct file_type from point32_hp.avalon_claim_lines limit 1),left(cast(current_timestamp() AS STRING),10), substring(cast(current_timestamp() AS STRING),12,8),'','','','V3.0') as c_4
# MAGIC
# MAGIC --Efren: commented select 'FHD' above and added below
# MAGIC   SELECT 'FHD','','', concat_ws('\t',*) as all_columns  FROM (SELECT
# MAGIC                                                                  'FHD' as Record_Type
# MAGIC                                                                 ,File_Type
# MAGIC                                                                 ,File_Creation_Date
# MAGIC                                                                 ,File_Timestamp
# MAGIC                                                                 ,Health_Plan_ID
# MAGIC                                                                 ,Health_Plan_ID_Type
# MAGIC                                                                 ,Health_Plan_Test_Region_Identifier
# MAGIC                                                                 ,File_Layout_Version
# MAGIC                                                               FROM point32_hp.avalon_claim_lines
# MAGIC                                                               LIMIT 1
# MAGIC                                                               )
# MAGIC   union 
# MAGIC   select c_1, c_2, c_3, concat_ws('\t',*) as all_columns from HP_CLN_LINES
# MAGIC   union 
# MAGIC   select 'FTR','','',concat_ws("\t",'FTR',(select count(*) from HP_CHD_LINES)+(select count(*) from HP_CLN_LINES))
# MAGIC )
# MAGIC --order by method below: puts file header first and then claim header/line info, file footer is last.
# MAGIC order by 
# MAGIC   case when c_1 = 'FHD' then '1'
# MAGIC   when c_1 = 'CHD' then concat(c_2,'2')
# MAGIC   when c_1 = 'CLN' then concat(c_2,'3')
# MAGIC   else '4' end, c_2, c_3;
# MAGIC   
# MAGIC select * from point32_hp.avalon_staging;

# COMMAND ----------

# MAGIC %md
# MAGIC ###Check for Null Values

# COMMAND ----------

# DBTITLE 1,Build and execute SQL statement to check for NULL values and display result - Not needed?
#describeExport = spark.sql("describe point32_hp.avalon_staging")
##display(describeExport)
#countExportColumns = describeExport.count() - 3 #describe sql statement lists all columns in the table but also includes 1 blank row and 2 rows related to partitions.
##print(countExportColumns)
#
#minColNbr = 1
#maxColNbr = countExportColumns
#print(f"Building statement for columns {minColNbr} through {maxColNbr}")
#
#iteratorColNbr = minColNbr
#
#while iteratorColNbr <= maxColNbr:
#    #print(f"beginning new loop. iteratorColNbr is {iteratorColNbr}")
#    if iteratorColNbr == 1:
#        nullCheckSqlStatement = f"CREATE OR REPLACE TEMPORARY VIEW hp_null_check AS SELECT {iteratorColNbr} as row_nbr, 'c_{iteratorColNbr}' as column_name, (SELECT COUNT(*) FROM point32_hp.avalon_staging WHERE c_{iteratorColNbr} IS NULL) as count_nulls FROM point32_hp.avalon_staging UNION "
#
#    if iteratorColNbr > 1 and iteratorColNbr < maxColNbr:
#        nullCheckSqlStatement = nullCheckSqlStatement + f"SELECT {iteratorColNbr} as row_nbr, 'c_{iteratorColNbr}' as column_name, (SELECT COUNT(*) FROM point32_hp.avalon_staging WHERE c_{iteratorColNbr} IS NULL) as count_nulls FROM point32_hp.avalon_staging UNION "
#
#    elif iteratorColNbr == maxColNbr:
#        nullCheckSqlStatement = nullCheckSqlStatement + f"SELECT {iteratorColNbr} as row_nbr, 'c_{iteratorColNbr}' as column_name, (SELECT COUNT(*) FROM point32_hp.avalon_staging WHERE c_{iteratorColNbr} IS NULL) as count_nulls FROM point32_hp.avalon_staging"
#
#    iteratorColNbr = iteratorColNbr + 1
#
#print(f"nullCheckSqlStatement: {nullCheckSqlStatement}")
#
#spark.sql(f"{nullCheckSqlStatement}")
#queryResult = spark.sql("select * from hp_null_check order by count_nulls desc, row_nbr asc")
#display(queryResult)

# COMMAND ----------

# DBTITLE 1,Prematurely stop / Exit notebook if there are NULLs (only works if this notebook is run from another place or Run All is used)
# nullCount = spark.sql("select count(*) from hp_null_check where count_nulls > 0").collect()[0][0]
# #nullCount = 1 #testing
# #print(f"number of null values = {nullCount}")

# if nullCount > 0:
#     dbutils.notebook.exit("There are null values in the data to be exported. Review hp_null_check view to see column(s) with nulls.")
# else:
#     print("No null values in the data to be exported - continuing notebook run.")

# COMMAND ----------

# MAGIC %md
# MAGIC ##Export Avalon Data

# COMMAND ----------

# MAGIC %md
# MAGIC ###SQL for Export
# MAGIC Write SQL statement to determine what data to export

# COMMAND ----------

# DBTITLE 1,Build SQL statement to select data for export - for older version of code with individual columns
# #Reuses minColNbr and maxColNbr defined earlier
# iteratorColNbr = minColNbr

# while iteratorColNbr <= maxColNbr:
#     #print(f"beginning new loop. iteratorColNbr is {iteratorColNbr}")
#     if iteratorColNbr == 1:
#         exportSqlStatement = f"SELECT CASE WHEN c_{iteratorColNbr} = '' THEN null ELSE UPPER(c_{iteratorColNbr}) END as c_{iteratorColNbr}, "

#     if iteratorColNbr > 1 and iteratorColNbr < maxColNbr:
#         exportSqlStatement = exportSqlStatement + f"CASE WHEN c_{iteratorColNbr} = '' THEN null ELSE UPPER(c_{iteratorColNbr}) END as c_{iteratorColNbr}, "

#     elif iteratorColNbr == maxColNbr:
#         exportSqlStatement = exportSqlStatement + f"CASE WHEN c_{iteratorColNbr} = '' THEN null ELSE UPPER(c_{iteratorColNbr}) END as c_{iteratorColNbr} from point32_hp.avalon_staging order by case when c_1 = 'FHD' then '1' when c_1 = 'CHD' then concat(c_2,'2') when c_1 = 'CLN' then concat(c_2,'3') else '4' end, c_2, c_3"

#     iteratorColNbr = iteratorColNbr + 1

# print(f"exportSqlStatement: {exportSqlStatement}")

# COMMAND ----------

# DBTITLE 1,Build SQL statement to select data for export V2
exportSqlStatement = "SELECT all_columns FROM point32_hp.avalon_staging order by case when c_1 = 'FHD' then '1' when c_1 = 'CHD' then concat(c_2,'2') when c_1 = 'CLN' then concat(c_2,'3') else '4' end, c_2, int(c_3)"

#test with very small sample
#exportSqlStatement = "SELECT all_columns FROM (SELECT * FROM point32_hp.avalon_staging WHERE C_1 IN ('FHD','FTR') UNION (SELECT * FROM point32_hp.avalon_staging WHERE C_1 = 'CHD' LIMIT 5) UNION (SELECT * FROM point32_hp.avalon_staging WHERE C_1 = 'CLN' LIMIT 5)) order by case when c_1 = 'FHD' then '1' when c_1 = 'CHD' then concat(c_2,'2') when c_1 = 'CLN' then concat(c_2,'3') else '4' end, c_2, c_3"
    
print(f"exportSqlStatement: {exportSqlStatement}")

# COMMAND ----------

# MAGIC %md
# MAGIC ###Run Export
# MAGIC Use SQL defined in last step(s) to generate dataframe and export it

# COMMAND ----------

# DBTITLE 1,Run SQL to dataframe and create folder with that data file (and other hidden files)
#testing export functionality
df_export = spark.sql(f"{exportSqlStatement}")
display(df_export)

if exportFlag == 'Y':
    #df_export.coalesce(1).write.mode("overwrite").format("csv").option("header", "false").option("delimiter", "\t").save("abfss://point32-hp@dlsoipdimaintest2.dfs.core.windows.net/exports/avalon_output")
    #Above version of code puts "" around columns - around the entire line of export since it is just one column. Taking out delimiter option below fixes this, no "" anymore.
    df_export.coalesce(1).write.mode("overwrite").format("csv").option("header", "false").save("abfss://point32-hp@dlsoipdimaintest2.dfs.core.windows.net/exports/avalon_output")

# COMMAND ----------

# DBTITLE 1,Move and rename exported data file and remove other hidden files
if exportFlag == 'Y':
    #uses: from datetime import datetime
    timestamp = datetime.now()
    utcTimestamp = timestamp.strftime("%Y-%m-%d %H:%M:%S")
    print(f"utcTimestamp: {utcTimestamp}")
    
    chosenTimezone = "US/Eastern"
    chosenTimestamp = spark.sql(f"select from_utc_timestamp('{utcTimestamp}','{chosenTimezone}') as timestamp_for_chosen_timezone").collect()[0][0]
    print(f"chosenTimestamp: {chosenTimestamp} is {chosenTimezone} time")
    
    exportTimestamp = timestamp.strftime("%Y%m%d%H%M%S") #use this line for UTC timestamp
    #exportTimestamp = chosenTimestamp.strftime("%Y%m%d%H%M%S") #use this line for chosen timestamp
    print(f"exportTimestamp = {exportTimestamp}")
    
    #folder that is created by export/write function performed earlier
    export_location = dbutils.fs.ls("abfss://point32-hp@dlsoipdimaintest2.dfs.core.windows.net/exports/avalon_output/")
    display(export_location)
    
    #desired name of exported file
    desiredExportName = f"AVALON_HPCLAIM_DATA_{exportTimestamp}.TXT"
    desiredExportDestination = "abfss://point32-hp@dlsoipdimaintest2.dfs.core.windows.net/exports/"
    
    while export_location:
        export_file = export_location.pop(0).path
        print(f"export_file about to be processed: {export_file}")
        
        #if desired file is found, move it outside export folder that was created and rename it
        #Single file with coalesced data has "part-00000" in the name.
        if export_file.find("part-00000") > 0:
            dbutils.fs.mv(f"{export_file}",f"{desiredExportDestination}{desiredExportName}")
            print(f"Moved file from {export_file} to {desiredExportDestination}{desiredExportName}")
        else:
            #print(f"file {export_file} file does not have PART in it")
            pass
    
    #Remove remaining files by deleting folder
    dbutils.fs.rm("abfss://point32-hp@dlsoipdimaintest2.dfs.core.windows.net/exports/avalon_output/",True)

# COMMAND ----------

# MAGIC %md
# MAGIC ##Read Exported Data
# MAGIC Read back in the exported data

# COMMAND ----------

# MAGIC %md
# MAGIC ###Define Schema
# MAGIC Define schema for the Avalon data about to be loaded.

# COMMAND ----------

# DBTITLE 1,Create readSchema - schema for table of read data
readSchema = StructType([
StructField("c_1",StringType(),True), 
StructField("c_2",StringType(),True), 
StructField("c_3",StringType(),True), 
StructField("c_4",StringType(),True), 
StructField("c_5",StringType(),True), 
StructField("c_6",StringType(),True), 
StructField("c_7",StringType(),True), 
StructField("c_8",StringType(),True), 
StructField("c_9",StringType(),True), 
StructField("c_10",StringType(),True), 
StructField("c_11",StringType(),True), 
StructField("c_12",StringType(),True), 
StructField("c_13",StringType(),True), 
StructField("c_14",StringType(),True), 
StructField("c_15",StringType(),True), 
StructField("c_16",StringType(),True), 
StructField("c_17",StringType(),True), 
StructField("c_18",StringType(),True), 
StructField("c_19",StringType(),True), 
StructField("c_20",StringType(),True), 
StructField("c_21",StringType(),True), 
StructField("c_22",StringType(),True), 
StructField("c_23",StringType(),True), 
StructField("c_24",StringType(),True), 
StructField("c_25",StringType(),True), 
StructField("c_26",StringType(),True), 
StructField("c_27",StringType(),True), 
StructField("c_28",StringType(),True), 
StructField("c_29",StringType(),True), 
StructField("c_30",StringType(),True), 
StructField("c_31",StringType(),True), 
StructField("c_32",StringType(),True), 
StructField("c_33",StringType(),True), 
StructField("c_34",StringType(),True), 
StructField("c_35",StringType(),True), 
StructField("c_36",StringType(),True), 
StructField("c_37",StringType(),True), 
StructField("c_38",StringType(),True), 
StructField("c_39",StringType(),True), 
StructField("c_40",StringType(),True), 
StructField("c_41",StringType(),True), 
StructField("c_42",StringType(),True), 
StructField("c_43",StringType(),True), 
StructField("c_44",StringType(),True), 
StructField("c_45",StringType(),True), 
StructField("c_46",StringType(),True), 
StructField("c_47",StringType(),True), 
StructField("c_48",StringType(),True), 
StructField("c_49",StringType(),True), 
StructField("c_50",StringType(),True), 
StructField("c_51",StringType(),True), 
StructField("c_52",StringType(),True), 
StructField("c_53",StringType(),True), 
StructField("c_54",StringType(),True), 
StructField("c_55",StringType(),True), 
StructField("c_56",StringType(),True), 
StructField("c_57",StringType(),True), 
StructField("c_58",StringType(),True), 
StructField("c_59",StringType(),True), 
StructField("c_60",StringType(),True), 
StructField("c_61",StringType(),True), 
StructField("c_62",StringType(),True), 
StructField("c_63",StringType(),True), 
StructField("c_64",StringType(),True), 
StructField("c_65",StringType(),True), 
StructField("c_66",StringType(),True), 
StructField("c_67",StringType(),True), 
StructField("c_68",StringType(),True), 
StructField("c_69",StringType(),True), 
StructField("c_70",StringType(),True), 
StructField("c_71",StringType(),True), 
StructField("c_72",StringType(),True), 
StructField("c_73",StringType(),True), 
StructField("c_74",StringType(),True), 
StructField("c_75",StringType(),True), 
StructField("c_76",StringType(),True), 
StructField("c_77",StringType(),True), 
StructField("c_78",StringType(),True), 
StructField("c_79",StringType(),True), 
StructField("c_80",StringType(),True), 
StructField("c_81",StringType(),True), 
StructField("c_82",StringType(),True)
])

# COMMAND ----------

# MAGIC %md
# MAGIC ###Load Data
# MAGIC Load data from most recently exported .txt file to a dataframe and then save as a SQL table

# COMMAND ----------

# DBTITLE 1,Read data from exported txt file and put into SQL table
#desiredExportDestination reused from above. Creating dataframe with results of dbutils.fs.ls
desiredExportDestination = "abfss://point32-hp@dlsoipdimaintest2.dfs.core.windows.net/exports/"
readDf = dbutils.fs.ls(desiredExportDestination)
display(readDf)
readDf = spark.createDataFrame(readDf)

#placing file listing into a temporary view called export_location_file_list
readDf.createOrReplaceTempView("export_location_file_list")
#select path for most recently made txt file. Txt files in this location are named with a timestamp included so descending limit 1 will grab latest file
readFile = spark.sql("select path from export_location_file_list where name like '%.TXT' order by name desc limit 1").collect()[0][0]
print(f"most recent avalon export file is: {readFile}")

#load data from a file into a dataframe, using a pre-defined schema for headers.
read_data = (spark.read
.format("csv")
.option("header", "false")
.option("delimiter","\t")
.option("inferSchema", "false")
.schema(readSchema)
.load(readFile)
)

#overwrite previous point32_hp.read_test loads
read_data.write.mode("overwrite").format("delta").saveAsTable("point32_hp.read_test")

readResult = spark.sql("select * from point32_hp.read_test")
display(readResult)

# COMMAND ----------

# MAGIC %md
# MAGIC ###Row Count Check
# MAGIC Exit notebook if counts of CHD/CLN lines do not match from various steps of the process

# COMMAND ----------

#check that count of distinct claim numbers at end of process matches the start
distinctClaimCount = spark.sql("SELECT COUNT(DISTINCT Claim_Number) FROM point32_hp.avalon_claim_lines").collect()[0][0]

chdViewCount = spark.sql("select count(*) from HP_CHD_LINES").collect()[0][0]
clnViewCount = spark.sql("select count(*) from HP_CLN_LINES").collect()[0][0]

stageCount = spark.sql("select count(*) from point32_hp.avalon_staging where c_1 in ('CHD','CLN')").collect()[0][0] #filter out the FHD line and FTR line

exportDfCount = df_export.count() - 2 # subtract 2 because this dataframe includes a FHD and a FTR line

readCount = spark.sql("select count(*) from point32_hp.read_test where c_1 in ('CHD','CLN')").collect()[0][0] #filter out the FHD line and FTR line

if distinctClaimCount == chdViewCount and chdViewCount + clnViewCount == stageCount == exportDfCount == readCount:
    print("SUCCESS: one CHD line per Claim Number and all values are equal.")
    print(f"chdViewCount + clnViewCount = {chdViewCount + clnViewCount}. stageCount = {stageCount}. exportDfCount = {exportDfCount}. readCount = {readCount}")
else:
    dbutils.notebook.exit(f"Values do not match. They are: chdViewCount + clnViewCount = {chdViewCount + clnViewCount}. stageCount = {stageCount}. exportDfCount = {exportDfCount}. readCount = {readCount}")

# COMMAND ----------

# MAGIC %md
# MAGIC ###Column Check
# MAGIC Check a small sample of data to see if column alignment looks okay.

# COMMAND ----------

# DBTITLE 1,SQL statement to read CHD lines from read_test - coalesce nulls to blank ('')
objct = "point32_hp.read_test"

describeDf = spark.sql(f"describe {objct}")
display(describeDf)

#Placing describe results in a view to count how many columns exist and filter by data_type. 
#I think partitions and other elements can show up in describe but have no data_type.
describeDf.createOrReplaceTempView(f"describe_object")
countDescribeColumns = spark.sql(f" select count(*) from describe_object where length(data_type) > 1 ").collect()[0][0]
print(countDescribeColumns)

minColNbr = 1
maxColNbr = countDescribeColumns

iteratorColNbr = minColNbr

while iteratorColNbr <= maxColNbr:
    #print(f"beginning new loop. iteratorColNbr is {iteratorColNbr}")
    if iteratorColNbr == 1:
        readChdSqlStatement = f" select coalesce(c_{iteratorColNbr},'') as c_{iteratorColNbr}, "

    if iteratorColNbr > 1 and iteratorColNbr < maxColNbr:
        readChdSqlStatement = readChdSqlStatement + f"coalesce(c_{iteratorColNbr},'') as c_{iteratorColNbr}, "

    elif iteratorColNbr == maxColNbr:
        readChdSqlStatement = readChdSqlStatement + f"coalesce(c_{iteratorColNbr},'') as c_{iteratorColNbr} from point32_hp.read_test where c_1 = 'CHD' "

    iteratorColNbr = iteratorColNbr + 1

print(f"readChdSqlStatement: {readChdSqlStatement}")

# COMMAND ----------

# DBTITLE 1,SQL statement to read CLN lines from read_test - coalesce nulls to blank ('')
objct = "point32_hp.read_test"

describeDf = spark.sql(f"describe {objct}")
display(describeDf)

#Placing describe results in a view to count how many columns exist and filter by data_type. 
#I think partitions and other elements can show up in describe but have no data_type.
describeDf.createOrReplaceTempView(f"describe_object")
countDescribeColumns = spark.sql(f" select count(*) from describe_object where length(data_type) > 1 ").collect()[0][0]
print(countDescribeColumns)

minColNbr = 1
maxColNbr = countDescribeColumns - 3 # -3 because that's how many placeholders were used for CLN lines

iteratorColNbr = minColNbr

while iteratorColNbr <= maxColNbr:
    #print(f"beginning new loop. iteratorColNbr is {iteratorColNbr}")
    if iteratorColNbr == 1:
        readClnSqlStatement = f" select coalesce(c_{iteratorColNbr},'') as c_{iteratorColNbr}, "

    if iteratorColNbr > 1 and iteratorColNbr < maxColNbr:
        readClnSqlStatement = readClnSqlStatement + f"coalesce(c_{iteratorColNbr},'') as c_{iteratorColNbr}, "

    elif iteratorColNbr == maxColNbr:
        readClnSqlStatement = readClnSqlStatement + f"coalesce(c_{iteratorColNbr},'') as c_{iteratorColNbr} from point32_hp.read_test where c_1 = 'CLN' "

    iteratorColNbr = iteratorColNbr + 1

print(f"readClnSqlStatement: {readClnSqlStatement}")

# COMMAND ----------

# DBTITLE 1,check CHD before/after export
#find any lines in HP_CHD_LINES that don't exactly match what is in {readChdSqlStatement}
check1A = spark.sql(f" select * from HP_CHD_LINES EXCEPT {readChdSqlStatement}")               
display(check1A)
#find any lines in {readChdSqlStatement} that don't exactly match what is in HP_CHD_LINES
check1B = spark.sql(f" {readChdSqlStatement} EXCEPT select * from HP_CHD_LINES ")               
display(check1B)

# COMMAND ----------

chdDiscrepancyCount = check1A.count() + check1B.count()
if chdDiscrepancyCount > 0:
    dbutils.notebook.exit(f" {chdDiscrepancyCount} discrepancies exist among CHD lines. Review displayed data above")
else:
    print({chdDiscrepancyCount})
    print("SUCCESS: 0 discrepancies were found among CHD lines.")

# COMMAND ----------

# DBTITLE 1,check CLN before/after export
#find any lines in HP_CHD_LINES that don't exactly match what is in {readChdSqlStatement}
check2A = spark.sql(f" select * from HP_CLN_LINES EXCEPT {readClnSqlStatement}")               
display(check2A)
#find any lines in {readChdSqlStatement} that don't exactly match what is in HP_CHD_LINES
check2B = spark.sql(f" {readClnSqlStatement} EXCEPT select * from HP_CLN_LINES ")               
display(check2B)

# COMMAND ----------

clnDiscrepancyCount = check2A.count() + check2B.count()
if clnDiscrepancyCount > 0:
    dbutils.notebook.exit(f" {clnDiscrepancyCount} discrepancies exist among CLN lines. Review displayed data above")
else:
    print({clnDiscrepancyCount})
    print("SUCCESS: 0 discrepancies were found among CLN lines.")

# COMMAND ----------

# DBTITLE 1,Check FHD before/after export
fhd1 = spark.sql("select concat_ws('\t',coalesce(c_1,''),coalesce(c_2,''),coalesce(c_3,''),coalesce(c_4,''),coalesce(c_5,''),coalesce(c_6,''),coalesce(c_7,''),coalesce(c_8,'')) from point32_hp.read_test where c_1 = 'FHD'")
fhdCount1 = fhd1.count()
#print(fhdCount1)
fhdLine1 = fhd1.collect()[0][0]
#print(fhdLine1)

fhd2 = spark.sql("select all_columns from point32_hp.avalon_staging where c_1 = 'FHD'")
fhdCount2 = fhd2.count()
#print(fhdCount2)
fhdLine2 = fhd2.collect()[0][0]
#print(fhdLine2)

#exit notebook if number of FHD lines is not 1
if fhdCount1 != 1 or fhdCount2 != 1:
    dbutils.notebook.exit(f"More than 1 FHD line exists. There are {fhdCount1} FHD line(s) before export and {fhdCount2} FHD line(s) after export.")

#exit notebook if FHD lines do not match
if fhdLine1 == fhdLine2:
    print("A singular FHD line remained before and after export and they match")
else:
    dbutils.notebook.exit(f"The FHD line before/after export do not match.\n FHD line before export with ' ' turned to ~ is :'{fhdLine1.replace(' ','~')}'\n FHD line after export with ' ' turned to ~ is  :'{fhdLine2.replace(' ','~')}'")

# COMMAND ----------

# DBTITLE 1,Check FTR before/after export
ftr1 = spark.sql("select concat_ws('\t',coalesce(c_1,''),coalesce(c_2,'')) from point32_hp.read_test where c_1 = 'FTR'")
ftrCount1 = ftr1.count()
#print(ftrCount1)
ftrLine1 = ftr1.collect()[0][0]
#print(ftrLine1)

ftr2 = spark.sql("select all_columns from point32_hp.avalon_staging where c_1 = 'FTR'")
ftrCount2 = ftr2.count()
#print(ftrCount2)
ftrLine2 = ftr2.collect()[0][0]
#print(ftrLine2)

#exit notebook if number of FTR lines is not 1
if ftrCount1 != 1 or ftrCount2 != 1:
    dbutils.notebook.exit(f"More than 1 FTR line exists. There are {ftrCount1} FTR line(s) before export and {ftrCount2} FTR line(s) after export.")

#exit notebook if FTR lines do not match
if ftrLine1 == ftrLine2:
    print("A singular FTR line remained before and after export and they match")
else:
    dbutils.notebook.exit(f"The FTR line before/after export do not match.\n FTR line before export with ' ' turned to ~ is :'{ftrLine1.replace(' ','~')}'\n FTR line after export with ' ' turned to ~ is  :'{ftrLine2.replace(' ','~')}'")

# COMMAND ----------

# MAGIC %md
# MAGIC ###Line Type Distribution

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 
# MAGIC   c_1 as Record_Type
# MAGIC ,FORMAT_NUMBER(COUNT(c_1),'#,###') as Record_Count
# MAGIC ,FORMAT_NUMBER(COUNT(DISTINCT c_2),'#,###') as Claim_Number_Count
# MAGIC FROM point32_hp.read_test
# MAGIC GROUP BY c_1

# COMMAND ----------

# MAGIC %md
# MAGIC ##Error Testing
# MAGIC Manual testing in case errors were found

# COMMAND ----------

#Test = spark.sql(f"select 'chd_view' as place, * from hp_chd_lines where c_2 = '210118M60F25' and c_21 = 'U' UNION ALL select 'read', * from ({readChdSqlStatement} and c_2 = '210118M60F25' and c_21 = 'U') ")
#display(Test)