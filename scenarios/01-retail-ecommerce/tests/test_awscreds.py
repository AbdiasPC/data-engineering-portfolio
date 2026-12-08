"""Credentials as shell exports, for DuckDB inside Airflow tasks."""

import subprocess

import boto3

from retail.awscreds import exports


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
