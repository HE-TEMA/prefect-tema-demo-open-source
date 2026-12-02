import sys

from minio_client import minio_client

filename = sys.argv[1]
bucket = "naples"

client = minio_client()
client.fget_object(bucket, filename, filename)
print(f"Downloaded {filename}")
