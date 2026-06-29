# Databricks notebook source
# MAGIC %pip install confluent_kafka
# MAGIC

# COMMAND ----------

# MAGIC %pip install kafka_python

# COMMAND ----------

# MAGIC  %restart_python

# COMMAND ----------

from kafka import KafkaProducer
from kafka.errors import KafkaError
import json
import logging
import ssl
import socket
import os

# Configure logging
logging.basicConfig(level=logging.INFO)  # Corrected this line

notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
print(f"Notebook Path: {notebook_path}")

# Kafka broker address
bootstrap_servers = 'hspe-dev-kafka-0-client.hspe-rg-ff4e11e.svc.prod1-us-central1.gke.kaas-prod-us.gcp.extscloud.com:16830'
logging.info(f"Boostrap Servers : {bootstrap_servers}")

# Security settings
security_protocol = "SSL"
sasl_mechanism = "PLAIN"
'''
ssl_cafile = "/dbfs/FileStore/shared_uploads/rgolla6@optumcloud.com/ca.crt"
ssl_certfile = "/dbfs/FileStore/shared_uploads/rgolla6@optumcloud.com/cert.pem"
ssl_keyfile = "/dbfs/FileStore/shared_uploads/rgolla6@optumcloud.com/key.pem"
keystore_path = "/dbfs/FileStore/shared_uploads/rgolla6@optumcloud.com/keystore.jks"

'''
# Check if the files exist
try:
    print(dbutils.fs.ls("/Workspace/Users/rgolla6@optumcloud.com/test2/HSPEKafka/"))
except Exception as e:
    print(f"Error: {e}")

# Corrected file paths
ssl_cafile = "/Workspace/Users/rgolla6@optumcloud.com/test2/HSPEKafka/ca.crt"
ssl_certfile = "/Workspace/Users/rgolla6@optumcloud.com/test2/HSPEKafka/cert.pem"
ssl_keyfile = "/Workspace/Users/rgolla6@optumcloud.com/test2/HSPEKafka/key.pem"
keystore_path = "/Workspace/Users/rgolla6@optumcloud.com/test2/HSPEKafka/keystore.jks"

keystore_password = 'EGynoc1pZWKkBm9U'

# Create SSL context
context = ssl.create_default_context()
context.load_verify_locations(ssl_cafile)
context.load_cert_chain(certfile=ssl_certfile, keyfile=ssl_keyfile)
context.options &= ssl.OP_NO_TLSv1
context.options &= ssl.OP_NO_TLSv1_1

# Kafka topic
topic_name = "hspe-rg-ff4e11e_hspe-dev.InputTopic"

# Message to send
message = {
  "resourceType": "Patient",
  "id": "test-795c2a85-0c93-43b1-9ad0-8c0fbe2c5fa8", 
  "meta": {
    "source": "CDB_CS", 
    "lastUpdated": "2024-01-30T18:52:25.874+00:00" 
  },
  "extension": [
    {
      "url": "https://github.optum.com/pages/HealthcareMatching/hcm-microsite/fhir-extensions/imdm/#genderTimeStamp",
      "valueDateTime": "2024-01-30T18:52:25.874+00:00"
    },
    {
      "url": "https://github.optum.com/pages/HealthcareMatching/hcm-microsite/fhir-extensions/imdm/#birthTimeStamp",
      "valueDateTime": "2024-01-30T18:52:25.874+00:00"
    }
  ],
  "identifier": [ 
    {
      "system": "http://hl7.org/fhir/sid/us-ssn",
      "value": "S308403984091380",
      "period": {
        "start": "2024-01-30T18:52:25.874+00:00" 
      }
    },
    {
      "system": "http://hl7.org/fhir/sid/us-mbi",
      "value": "2WU0XU8EU03",
      "period": {
        "start": "2024-01-30T18:52:25.874+00:00" 
      }
    },
    {
      "type": {
        "coding": [
          {
            "code": "MR"
          }
        ]
      },
      "system": "2.16.840.1.113883.3.2966.2", 
      "value": "00135185H2228021968487152", 
      "period": {
        "start": "2024-01-30T18:52:25.874+00:00" 
      }
    }
  ],
  "name": [
    {
      "use": "usual",
      "given": [
        "Testname1", 
        "testname2" 
      ],
      "family": "FamilyName", 
      "period": {
        "start": "2024-01-30T18:52:25.874+00:00" 
      }
    }
  ],
  "gender": "male",
  "birthDate": "2024-09-28", 
  "address": [
    {
      "use": "home", 
      "city": "Minneapolis",
      "line": [
        "1234 fake street", 
        "apt 101" 
      ],
      "state": "MN",
      "country": "US",
      "postalCode": "55346",
      "period": {  
        "start": "2016-02-22T06:00:00+00:00",
        "end": "9999-12-31T06:00:00+00:00" 
      },
      "extension": [
        {
          "url": "https://github.optum.com/pages/HealthcareMatching/hcm-microsite/fhir-extensions/imdm/#address-srcTmStmp",
          "valueDateTime": "2024-01-30T18:52:25.874+00:00" 
        }
      ]
    }
  ],
  "telecom": [ 
    {
      "use": "home", 
      "value": "7381200937",
      "period": {
        "start": "2024-01-30T18:52:25.874+00:00" 
      },
      "system": "phone" 
    },
    {
      "use": "home", 
      "system": "email", 
      "value": "test-test456@optum.com",
      "period": {
        "start": "2024-01-30T18:52:25.874+00:00" 
      }
    }
  ]
}

# Create a producer
producer = KafkaProducer(
    bootstrap_servers=bootstrap_servers,
    security_protocol=security_protocol,
    ssl_context=context,
    ssl_check_hostname=True,
    request_timeout_ms=30000,  # 30 seconds
    metadata_max_age_ms=60000,  # 60 seconds
    ssl_cafile=ssl_cafile,
    ssl_certfile=ssl_certfile,
    ssl_keyfile=ssl_keyfile,
    value_serializer=lambda x: json.dumps(x).encode('utf-8'),
    api_version=(3,7,2)
)
#client = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
#client.connect((socket.gethostbyname(socket.gethostname()), 16830))
def send_message(topic, message):
    try:
        future = producer.send(topic, message)
        print(f"Message : {message}")
        logging.info(f" Raw Message : {message}")
        record_metadata = future.get(timeout=10)
        logging.info(f"Message sent to {record_metadata.topic} partition {record_metadata.partition} offset {record_metadata.offset}")
    except KafkaError as e:
        logging.error(f"Error sending message: {e}")
    except Exception as e:
        logging.error(f"An unexpected error occurred: {e}")

print(f"Topic Name : {topic_name}")
send_message(topic_name, message)

producer.flush()
# Close the producer
producer.close()

# COMMAND ----------

from confluent_kafka import Producer, Consumer, KafkaError
import json

ssl_cafile = f"/Workspace/Users/rgolla6@optumcloud.com/HSPEKafka/ca.crt"
ssl_certfile = f"/Workspace/Users/rgolla6@optumcloud.com/HSPEKafka/cert.pem"
ssl_keyfile = f"/Workspace/Users/rgolla6@optumcloud.com/HSPEKafka/key.pem"

config = {
        'bootstrap.servers': 'hspe-dev-kafka-0-client.hspe-rg-ff4e11e.svc.prod1-us-central1.gke.kaas-prod-us.gcp.extscloud.com:16830',
        'security.protocol': 'SSL',
        'ssl.ca.location':ssl_cafile, # certifi.where()
        'ssl.certificate.location': ssl_certfile,
        'ssl.key.location': ssl_keyfile,
    "enable.auto.commit": "false",
    "group.id": "hspe-rg-ff4e11e_hspe-dev",
    "auto.offset.reset": "earliest",
}
topic_name = "hspe-rg-ff4e11e_hspe-dev.InputTopic"

# Consumer example
consumer = Consumer(config)
consumer.subscribe([topic_name])

while True:
    msg = consumer.poll(1.0)

    if msg is None:
        continue
    if msg.error():
        if msg.error().code() == KafkaError._PARTITION_EOF:
            continue
        else:
            print(msg.error())
            break
print('Received message: {}'.format(msg.value().decode('utf-8')))
consumer.close()


# COMMAND ----------

import socket
sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
result = sock.connect(('hspe-dev-kafka-0-client.hspe-rg-ff4e11e.svc.prod1-us-central1.gke.kaas-prod-us.gcp.extscloud.com',16830))
print(result)
if result == 0:
   print("Port is open")
else:
   print("Port is not open")
sock.close()

# COMMAND ----------

df = spark.read.option("header","true").parquet("abfss://dvu@dlsoipdimaintest2.dfs.core.windows.net/Data/hspepdi/member-mastering/2024083000001/03042025/5.1/Leaf.parquet/")
df.createOrReplaceTempView("HSPELeaf")
display(df)

# COMMAND ----------

# MAGIC %scala
# MAGIC import org.apache.spark.sql.SparkSession
# MAGIC
# MAGIC // Create a Spark session
# MAGIC val spark = SparkSession.builder.appName("Example").getOrCreate()
# MAGIC
# MAGIC // Execute the SQL query
# MAGIC val df = spark.sql("SELECT * FROM HSPELeaf")
# MAGIC
# MAGIC // Collect the DataFrame to an array
# MAGIC val records = df.collect()
# MAGIC
# MAGIC // Loop through each record
# MAGIC records.foreach { row =>
# MAGIC   // Access each column by name or index
# MAGIC   val column1 = row.getAsString // Replace "column1" with your actual column name
# MAGIC   val column2 = row.getAsInt    // Replace "column2" with your actual column name
# MAGIC   // Process each record as needed
# MAGIC   println(s"Column1: $column1, Column2: $column2")
# MAGIC }
# MAGIC
# MAGIC // Stop the Spark session
# MAGIC spark.stop()