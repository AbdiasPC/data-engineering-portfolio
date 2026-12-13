"""Credentials as shell exports, for DuckDB inside Airflow tasks."""

import json
import subprocess

import boto3
import psycopg
from botocore.stub import Stubber

from dataplat.awscreds import database_url, exports


def test_session_credentials_become_quoted_exports():
    session = boto3.Session(
        aws_access_key_id="ASIAEXAMPLE",
        aws_secret_access_key="se'cret/+=",
        aws_session_token="tok en",
        region_name="us-east-2",
    )
    text = exports(session)
    assert "export AWS_ACCESS_KEY_ID=ASIAEXAMPLE" in text
    # eval in a real shell gets the exact values back, quotes and spaces included
    out = subprocess.run(
        ["bash", "-c", f'{text}\nprintf "%s|%s" "$AWS_SECRET_ACCESS_KEY" "$AWS_SESSION_TOKEN"'],
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    assert out == "se'cret/+=|tok en"


def test_long_term_keys_have_no_token_line():
    session = boto3.Session(aws_access_key_id="AKIA1", aws_secret_access_key="s")
    assert "AWS_SESSION_TOKEN" not in exports(session)


def test_nothing_is_printed_without_credentials(monkeypatch, tmp_path):
    for name in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "AWS_PROFILE"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("AWS_CONFIG_FILE", str(tmp_path / "none"))
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", str(tmp_path / "none"))
    monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "true")
    assert exports(boto3.Session()) == ""


def test_the_store_url_carries_the_current_password_quoted():
    client = boto3.client("secretsmanager", region_name="us-east-2")
    arn = "arn:aws:secretsmanager:us-east-2:123456789012:secret:rds!db-1"
    secret = {"username": "retail", "password": "p@ss:w/rd#?&"}
    with Stubber(client) as stub:
        stub.add_response(
            "get_secret_value",
            {"SecretString": json.dumps(secret)},
            {"SecretId": arn},
        )
        url = database_url(arn, "store.example.internal:5432", client=client)
    assert url.endswith("@store.example.internal:5432/retail?sslmode=require")
    # libpq reads back the exact password, special characters included
    params = psycopg.conninfo.conninfo_to_dict(url)
    assert params["user"] == "retail" and params["password"] == "p@ss:w/rd#?&"
    assert params["host"] == "store.example.internal" and params["sslmode"] == "require"
