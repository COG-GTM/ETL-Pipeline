import os
import subprocess
import sys
from pathlib import Path

import boto3
import botocore.exceptions
import pandas as pd
import pytest
from botocore.stub import ANY, Stubber

from src import load_data_to_s3
from src.load_data_to_s3 import df_to_s3

REPO_ROOT = Path(__file__).resolve().parents[1]
OWNER = "111122223333"


@pytest.fixture
def stubber(monkeypatch):
    """Stub the S3 client that df_to_s3 creates."""
    client = boto3.client("s3", region_name="us-west-2",
                          aws_access_key_id="test",
                          aws_secret_access_key="test")
    monkeypatch.setattr(load_data_to_s3, "connect_to_s3",
                        lambda *args, **kwargs: client)
    with Stubber(client) as stub:
        yield stub
        stub.assert_no_pending_responses()


@pytest.fixture
def df():
    """Minimal export frame with fictional data."""
    return pd.DataFrame({"vin": ["V1"], "buyer_name": ["Test Buyer"]})


def test_put_object_sends_expected_bucket_owner(stubber, df):
    """put_object must ask S3 to verify the bucket owner."""
    stubber.add_response(
        "put_object", {},
        {"Bucket": "bucket", "Key": "key.csv", "Body": ANY,
         "ExpectedBucketOwner": OWNER},
    )
    df_to_s3(df, "key.csv", "bucket", "test", "test", OWNER)


def test_upload_to_foreign_owned_bucket_raises(stubber, df):
    """A 403 from S3 (bucket owned by another account) must propagate."""
    stubber.add_client_error("put_object", service_error_code="AccessDenied",
                             http_status_code=403)
    with pytest.raises(botocore.exceptions.ClientError):
        df_to_s3(df, "key.csv", "bucket", "test", "test", "999999999999")


def test_missing_expected_bucket_owner_is_rejected(stubber, df):
    """Uploading without an expected owner is refused before any S3 call."""
    with pytest.raises(ValueError):
        df_to_s3(df, "key.csv", "bucket", "test", "test", None)


def test_main_exits_nonzero_without_bucket_config():
    """main.py must fail at startup when the S3 settings are blank."""
    # Blank values win over a local .env: load_dotenv does not override.
    env = dict(os.environ, S3_BUCKET="", S3_EXPECTED_BUCKET_OWNER="",
               PYTHONPATH=str(REPO_ROOT))
    result = subprocess.run(
        [sys.executable, str(REPO_ROOT / "main.py")],
        cwd=REPO_ROOT, env=env, capture_output=True, text=True, timeout=60,
    )
    assert result.returncode != 0
    assert "S3_BUCKET" in result.stderr
    assert "Extracting" not in result.stdout
    assert "successfully uploaded" not in result.stdout
