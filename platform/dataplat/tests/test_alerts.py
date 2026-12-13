"""Alerts: the heartbeat metric and the failure message."""

import boto3
from botocore.stub import ANY, Stubber

from dataplat.alerts import failed, failure_message, heartbeat, main

TOPIC = "arn:aws:sns:us-east-2:123456789012:retail-alerts"


def test_a_heartbeat_adds_one_successful_run():
    cloudwatch = boto3.client("cloudwatch", region_name="us-east-2")
    with Stubber(cloudwatch) as stub:
        stub.add_response(
            "put_metric_data",
            {},
            {
                "Namespace": "Retail",
                "MetricData": [
                    {
                        "MetricName": "SuccessfulRuns",
                        "Dimensions": [{"Name": "Dag", "Value": "retail_daily"}],
                        "Value": 1,
                        "Unit": "Count",
                    }
                ],
            },
        )
        assert heartbeat("Retail", cloudwatch) == "heartbeat: Retail/SuccessfulRuns +1"


def test_a_failed_run_publishes_its_id_to_the_topic():
    sns = boto3.client("sns", region_name="us-east-2")
    with Stubber(sns) as stub:
        stub.add_response(
            "publish",
            {"MessageId": "1"},
            {
                "TopicArn": TOPIC,
                "Subject": "retail_daily: run failed",
                "Message": ANY,
            },
        )
        assert failed(TOPIC, "scheduled__2026-12-12T03:00:00+00:00", sns) == (
            "failed: alert sent for scheduled__2026-12-12T03:00:00+00:00"
        )


def test_the_failure_message_names_the_run_and_where_to_look():
    subject, body = failure_message("manual__2026-12-11T17:34:28Z")
    assert subject == "retail_daily: run failed"
    assert "manual__2026-12-11T17:34:28Z" in body and "make vm-airflow-ui" in body


def test_without_targets_nothing_is_sent_and_nothing_fails(monkeypatch, capsys):
    monkeypatch.delenv("RETAIL_METRICS_NAMESPACE", raising=False)
    monkeypatch.delenv("RETAIL_ALERTS_TOPIC_ARN", raising=False)
    main(["heartbeat"])
    main(["failed", "--run-id", "manual__1"])
    out = capsys.readouterr().out
    assert "nothing sent" in out and out.count("nothing sent") == 2
