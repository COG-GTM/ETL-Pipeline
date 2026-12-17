from unittest import mock

import botocore.exceptions
import pandas as pd

from src import load_data_to_s3


def test_connect_to_s3_builds_client():
    with mock.patch.object(load_data_to_s3.boto3, "client", return_value="client") as client:
        assert load_data_to_s3.connect_to_s3("key", "secret", "eu-west-1") == "client"
    client.assert_called_once_with(
        "s3", region_name="eu-west-1", aws_access_key_id="key", aws_secret_access_key="secret"
    )


def test_df_to_s3_uploads_csv():
    df = pd.DataFrame({"a": [1, 2]})
    s3 = mock.Mock()
    with mock.patch.object(load_data_to_s3, "connect_to_s3", return_value=s3):
        load_data_to_s3.df_to_s3(df, "path/file.csv", "bucket", "k", "s")
    s3.put_object.assert_called_once()
    kwargs = s3.put_object.call_args.kwargs
    assert (kwargs["Bucket"], kwargs["Key"]) == ("bucket", "path/file.csv")
    assert kwargs["Body"].splitlines() == ["a", "1", "2"]


def test_df_to_s3_reports_client_error(capsys):
    s3 = mock.Mock()
    s3.put_object.side_effect = botocore.exceptions.ClientError(
        {"Error": {"Code": "AccessDenied", "Message": "denied"}}, "PutObject"
    )
    with mock.patch.object(load_data_to_s3, "connect_to_s3", return_value=s3):
        load_data_to_s3.df_to_s3(pd.DataFrame({"a": [1]}), "k", "b", "k", "s")
    assert "Failed to upload to S3" in capsys.readouterr().out
