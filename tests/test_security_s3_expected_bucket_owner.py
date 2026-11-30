import os
import subprocess
import sys
import unittest
from pathlib import Path
from unittest import mock

import boto3
import botocore.exceptions
import pandas as pd
from botocore.stub import ANY, Stubber

from src import load_data_to_s3
from src.load_data_to_s3 import df_to_s3

REPO_ROOT = Path(__file__).resolve().parents[1]
OWNER = "111122223333"


class ExpectedBucketOwnerTest(unittest.TestCase):
    def setUp(self):
        self.client = boto3.client(
            "s3", region_name="us-west-2", aws_access_key_id="test", aws_secret_access_key="test"
        )
        self.stubber = Stubber(self.client)
        patcher = mock.patch.object(load_data_to_s3, "connect_to_s3", return_value=self.client)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.df = pd.DataFrame({"vin": ["V1"], "buyer_name": ["Test Buyer"]})

    def test_put_object_sends_expected_bucket_owner(self):
        self.stubber.add_response(
            "put_object",
            {},
            {"Bucket": "bucket", "Key": "key.csv", "Body": ANY, "ExpectedBucketOwner": OWNER},
        )
        with self.stubber:
            df_to_s3(self.df, "key.csv", "bucket", "test", "test", OWNER)
        self.stubber.assert_no_pending_responses()

    def test_upload_to_foreign_owned_bucket_raises(self):
        self.stubber.add_client_error("put_object", service_error_code="AccessDenied", http_status_code=403)
        with self.stubber, self.assertRaises(botocore.exceptions.ClientError):
            df_to_s3(self.df, "key.csv", "bucket", "test", "test", "999999999999")

    def test_missing_expected_bucket_owner_is_rejected(self):
        with self.stubber, self.assertRaises(ValueError):
            df_to_s3(self.df, "key.csv", "bucket", "test", "test", None)


class MainConfigTest(unittest.TestCase):
    def test_main_exits_nonzero_without_bucket_config(self):
        env = {k: v for k, v in os.environ.items()
               if k not in ("S3_BUCKET", "S3_EXPECTED_BUCKET_OWNER")}
        env["PYTHONPATH"] = str(REPO_ROOT)
        result = subprocess.run(
            [sys.executable, str(REPO_ROOT / "main.py")],
            cwd="/", env=env, capture_output=True, text=True, timeout=60,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("S3_BUCKET", result.stderr)
        self.assertNotIn("successfully uploaded", result.stdout)


if __name__ == "__main__":
    unittest.main()
