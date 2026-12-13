"""Print the current AWS credentials as shell exports, for tools that need keys.

boto3 reads an ``aws login`` session (or any profile) by itself. DuckDB, which
dbt uses to read the lake from S3, only takes keys from its settings, so a task
that runs dbt first loads them into its own environment::

    eval "$(python -m dataplat.awscreds)" && dbt build ...

The keys are short-lived: boto3 refreshes the session when it needs to, so
each task gets fresh ones. Nothing is printed when no credentials are found,
so the same command works on a local lake. Values are shell-quoted and never
logged: ``eval`` consumes them.

``database-url`` prints the store's connection string on AWS, where RDS keeps
the password in Secrets Manager and rotates it. A task reads it into its own
environment when it starts, so it always has the current password::

    RETAIL_DATABASE_URL="$(python -m dataplat.awscreds database-url)" && ...

It reads the secret's ARN and the host from ``RETAIL_DATABASE_SECRET_ARN`` and
``RETAIL_DATABASE_HOST`` (``host:port``), and the database name from
``RETAIL_DATABASE_NAME`` (default ``retail``).
"""

import json
import os
import shlex
import sys
from urllib.parse import quote

import boto3


def exports(session: boto3.Session | None = None) -> str:
    credentials = (session or boto3.Session()).get_credentials()
    if credentials is None:
        return ""
    frozen = credentials.get_frozen_credentials()
    values = {
        "AWS_ACCESS_KEY_ID": frozen.access_key,
        "AWS_SECRET_ACCESS_KEY": frozen.secret_key,
        "AWS_SESSION_TOKEN": frozen.token,
    }
    return "\n".join(
        f"export {name}={shlex.quote(value)}" for name, value in values.items() if value
    )


def database_url(secret_arn: str, host: str, database: str = "retail", client=None) -> str:
    """postgresql:// URL for the store, with the current user and password
    from its Secrets Manager secret. TLS is required: RDS supports it, and the
    password then never crosses the network in the clear."""
    client = client or boto3.client("secretsmanager")
    secret = json.loads(client.get_secret_value(SecretId=secret_arn)["SecretString"])
    user = quote(secret["username"], safe="")
    password = quote(secret["password"], safe="")
    return f"postgresql://{user}:{password}@{host}/{quote(database, safe='')}?sslmode=require"


def main(argv: list[str] | None = None) -> None:
    args = sys.argv[1:] if argv is None else argv
    if args == ["database-url"]:
        print(
            database_url(
                os.environ["RETAIL_DATABASE_SECRET_ARN"],
                os.environ["RETAIL_DATABASE_HOST"],
                os.environ.get("RETAIL_DATABASE_NAME", "retail"),
            )
        )
        return
    if args:
        sys.exit("usage: python -m dataplat.awscreds [database-url]")
    text = exports()
    if text:
        print(text)


if __name__ == "__main__":
    main()
