"""Tell someone when the pipeline stops working.

Two signals, sent by the last tasks of every DAG run:

* ``heartbeat``: a run finished without a failed task (a skipped run, once the
  replay is over, counts). It adds 1 to the CloudWatch metric
  ``Retail/SuccessfulRuns``. An alarm (Terraform, module retail_alerts) emails
  the alerts topic when the metric stays empty for three hours, which catches
  everything that silences the pipeline: failed runs, a stuck scheduler, the
  VM or Airflow down.
* ``failed``: a run had a failed task. It publishes a message to the SNS
  alerts topic right away, with the run's ID.

Both read their targets from the environment (``RETAIL_ALERTS_TOPIC_ARN``,
``RETAIL_METRICS_NAMESPACE``), set only on AWS. Without them, in CI and on a
laptop, they print what they would have sent and succeed, so the same DAG runs
everywhere.

    python -m retail.alerts heartbeat
    python -m retail.alerts failed --run-id manual__2026-12-11T17:34:28Z
"""

import argparse
import os

import boto3

METRIC = "SuccessfulRuns"
DAG_ID = "retail_daily"


def heartbeat(namespace: str | None, cloudwatch=None) -> str:
    if not namespace:
        return "heartbeat: no RETAIL_METRICS_NAMESPACE, nothing sent"
    cloudwatch = cloudwatch or boto3.client("cloudwatch")
    cloudwatch.put_metric_data(
        Namespace=namespace,
        MetricData=[
            {
                "MetricName": METRIC,
                "Dimensions": [{"Name": "Dag", "Value": DAG_ID}],
                "Value": 1,
                "Unit": "Count",
            }
        ],
    )
    return f"heartbeat: {namespace}/{METRIC} +1"


def failure_message(run_id: str) -> tuple[str, str]:
    subject = f"{DAG_ID}: run failed"
    body = "\n".join(
        [
            f"The run {run_id} of {DAG_ID} has a failed task.",
            "",
            "Where to look:",
            "  make vm-airflow-ui   the run, and the failed task's log",
            "  retail_executions    in the data_ops catalog: the outcome per table",
            "",
            "Every task is safe to clear and run again once the cause is fixed.",
        ]
    )
    return subject, body


def failed(topic_arn: str | None, run_id: str, sns=None) -> str:
    subject, body = failure_message(run_id)
    if not topic_arn:
        return f"failed: no RETAIL_ALERTS_TOPIC_ARN, nothing sent ({subject})"
    sns = sns or boto3.client("sns")
    sns.publish(TopicArn=topic_arn, Subject=subject, Message=body)
    return f"failed: alert sent for {run_id}"


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("heartbeat", help="count a run that finished without a failed task")
    fail = commands.add_parser("failed", help="send an alert for a run with a failed task")
    fail.add_argument("--run-id", required=True)
    args = parser.parse_args(argv)

    if args.command == "heartbeat":
        print(heartbeat(os.environ.get("RETAIL_METRICS_NAMESPACE")))
    else:
        print(failed(os.environ.get("RETAIL_ALERTS_TOPIC_ARN"), args.run_id))


if __name__ == "__main__":
    main()
