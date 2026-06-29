# Databricks notebook source

import requests
import json
import logging

# COMMAND ----------

import os
import json
import requests
import logging
import re
import sys


# Replace these values with your actual values
tenant_id = "db05faca-c82a-4b9d-b9c5-0f64b6755421"

client_id = "3e0ad9fb-5d57-4ff8-85d6-8b740a6d2237"
# dbutils.secrets.get("keyvault-managed", "PIPELINE-SP-CLIENT-ID")
print
client_secret = "BC18Q~ZX2YNLqhB05WUe-EdhjrqQRX4NZ_knbbkm"
#dbutils.secrets.get("keyvault-managed", "PIPELINE-SP-CLIENT-SECRET")
print(client_secret)
scope = 'https://graph.microsoft.com/.default'
grant_type = 'client_credentials'

# URL to get the token
url = f'https://login.microsoftonline.com/{tenant_id}/oauth2/v2.0/token'
print(url)

# Payload for the POST request
payload = {
    'client_id': client_id,
    'client_secret': client_secret,
    'scope': scope,
    'grant_type': grant_type
}

# Make the POST request
response = requests.post(url, data=payload)

# Check if the request was successful
if response.status_code == 200:
    access_token = response.json().get('access_token')
    print(f'Access Token: {access_token}')
else:
    print(f'Failed to get access token: {response.status_code}')
    print(response.json())

# COMMAND ----------

#calling ADF usign rest API
subscriptionId = "713c91d0-d2d9-49bf-9300-c7ded7170c69"
resourceGroupName="rg-main-test2"
factoryName = "adf-oipdi-main-test2"
pipelineName = "uhcmcaid-lab-weekly"

Adfpipleine_runAPI = "https://management.azure.com/subscriptions/713c91d0-d2d9-49bf-9300-c7ded7170c69/resourceGroups/rg-main-test2/providers/Microsoft.DataFactory/factories/adf-oipdi-main-test2/pipelines/uhcmcaid-lab-weekly/createRun?api-version=2018-06-01"

api_headers = {
    "Content-Type": "application/json",
    "Authorization": f"Bearer {access_token}"
}

#api_request = requests.post(Adfpipleine_runAPI,headers=api_headers,timeout=30)
api_request = requests.get(Adfpipleine_runAPI,headers=api_headers,timeout=30)


#response = requests.post(Adfpipleine_runAPI, data=payload)

api_request_json = api_request.json()
print(api_request_json)

# COMMAND ----------

# MAGIC %sh
# MAGIC response=$(curl 'http://169.254.169.254/metadata/identity/oauth2/token?api-version=2018-02-01&resource=https%3A%2F%2Fmanagement.azure.com%2F' -H Metadata:true -s)
# MAGIC access_token=$(echo $response | python -c 'import sys, json; print (json.load(sys.stdin)["access_token"])')
# MAGIC
# MAGIC payload='{}'
# MAGIC
# MAGIC curl -X POST "https://management.azure.com/subscriptions/713c91d0-d2d9-49bf-9300-c7ded7170c69/resourceGroups/rg-main-test2/providers/Microsoft.DataFactory/factories/adf-oipdi-main-test2/pipelines/uhcmcaid-lab-weekly/createRun?api-version=2018-06-01" -H "Authorization:Bearer $access_token" -H "Content-Type: application/json" -H "Content-Length: ${#payload}" -d "$payload"

# COMMAND ----------

import requests

# Define the service principal credentials
tenant_id = "your-tenant-id"
client_id = "your-client-id"
client_secret = "your-client-secret"

# Get the access token using the service principal
token_url = f"https://login.microsoftonline.com/{tenant_id}/oauth2/token"
token_data = {
    "grant_type": "client_credentials",
    "client_id": client_id,
    "client_secret": client_secret,
    "resource": "https://management.azure.com/"
}

response = requests.post(token_url, data=token_data)
access_token = response.json()["access_token"]

# Define the API endpoint and headers
subscriptionId = "713c91d0-d2d9-49bf-9300-c7ded7170c69"
resourceGroupName = "rg-main-test2"
factoryName = "adf-oipdi-main-test2"
pipelineName = "uhcmcaid-lab-weekly"

Adfpipleine_runAPI = f"https://management.azure.com/subscriptions/{subscriptionId}/resourceGroups/{resourceGroupName}/providers/Microsoft.DataFactory/factories/{factoryName}/pipelines/{pipelineName}/createRun?api-version=2018-06-01"

api_headers = {
    "Content-Type": "application/json",
    "Authorization": f"Bearer {access_token}"
}

# Make the POST request
api_request = requests.post(Adfpipleine_runAPI, headers=api_headers, timeout=30)

# Print the response
api_request_json = api_request.json()
print(api_request_json)