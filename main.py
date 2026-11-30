import os
import sys
from datetime import datetime
from dotenv import load_dotenv

from src.extract import extract_vehicle_sales_data
from src.transform import identify_and_remove_duplicated_data
from src.load_data_to_s3 import df_to_s3

# Load environment variables (only needed for local/dev testing)
load_dotenv()

# Read database and AWS credentials from .env
dbname = os.getenv("DB_NAME")
host = os.getenv("DB_HOST")
port = os.getenv("DB_PORT")
user = os.getenv("DB_USER")
password = os.getenv("DB_PASSWORD")
aws_access_key_id = os.getenv("aws_access_key_id")
aws_secret_access_key = os.getenv("aws_secret_access_key_id")

# S3 destination; the bucket must be owned by S3_EXPECTED_BUCKET_OWNER
# (12-digit AWS account ID)
s3_bucket = os.getenv("S3_BUCKET")
key = os.getenv("S3_KEY") or "auto_oem/etl/vehicle_sales_deduped.csv"
s3_expected_bucket_owner = os.getenv("S3_EXPECTED_BUCKET_OWNER")

required = {"S3_BUCKET": s3_bucket,
            "S3_EXPECTED_BUCKET_OWNER": s3_expected_bucket_owner}
missing = [name for name, value in required.items() if not value]
if missing:
    sys.exit(f"❌ Missing required configuration: {', '.join(missing)}")

# Track start time
start_time = datetime.now()

# Step 1: Extract data
print("\n🚗 Extracting and transforming vehicle sales + service data...")
vehicle_sales_df = extract_vehicle_sales_data(dbname, host, port, user, password)
print("✅ Extraction complete")

# Step 2: Remove duplicates
print("\n🧹 Removing duplicated rows...")
vehicle_sales_deduped = identify_and_remove_duplicated_data(vehicle_sales_df)
print("✅ Deduplication complete")

# Step 3: Upload to S3
print("\n☁️ Uploading cleaned data to S3...")
try:
    df_to_s3(vehicle_sales_deduped, key, s3_bucket, aws_access_key_id,
             aws_secret_access_key, s3_expected_bucket_owner)
except Exception as e:
    sys.exit(f"❌ S3 upload failed, aborting: {e}")
print("✅ Data successfully uploaded to S3")

# Step 4: Execution time
execution_time = datetime.now() - start_time
print(f"\n⏱️ Total execution time: {execution_time}")
