import boto3
from io import StringIO


def connect_to_s3(aws_access_key_id, aws_secret_access_key,
                  region_name='us-west-2'):
    return boto3.client(
        "s3",
        region_name=region_name,
        aws_access_key_id=aws_access_key_id,
        aws_secret_access_key=aws_secret_access_key
    )


def df_to_s3(df, key, s3_bucket, aws_access_key_id, aws_secret_access_key,
             expected_bucket_owner, region_name='us-west-2'):
    """Upload df as CSV; S3 rejects the write unless expected_bucket_owner
    owns s3_bucket. Upload errors propagate to the caller."""
    if not expected_bucket_owner:
        raise ValueError("expected_bucket_owner (AWS account ID that owns "
                         "the bucket) is required")

    csv_buffer = StringIO()
    df.to_csv(csv_buffer, index=False)

    s3_client = connect_to_s3(aws_access_key_id, aws_secret_access_key,
                              region_name)
    s3_client.put_object(
        Bucket=s3_bucket,
        Key=key,
        Body=csv_buffer.getvalue(),
        ExpectedBucketOwner=expected_bucket_owner,
    )
    print(f"✅ Uploaded {len(df)} rows to s3://{s3_bucket}/{key}")
