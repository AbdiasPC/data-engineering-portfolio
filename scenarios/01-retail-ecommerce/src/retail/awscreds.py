"""Print the current AWS credentials as shell exports, for tools that need keys.

boto3 reads an ``aws login`` session (or any profile) by itself. DuckDB, which
dbt uses to read the lake from S3, only takes keys from its settings, so a task
that runs dbt first loads them into its own environment::

    eval "$(python -m retail.awscreds)" && dbt build ...

The keys are short-lived: boto3 refreshes the session when it needs to, so
each task gets fresh ones. Nothing is printed when no credentials are found,
so the same command works on a local lake. Values are shell-quoted and never
logged: ``eval`` consumes them.
"""

import shlex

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


def main() -> None:
    text = exports()
    if text:
        print(text)


if __name__ == "__main__":
    main()
