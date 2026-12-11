#!/usr/bin/env bash
# Run a command on the runtime VM through Systems Manager (no SSH, no open
# port), as ssm-user, in the repository's clone on the VM, then print its
# output and exit with its status. The first call clones the (public)
# repository. Used by make vm-run, vm-deploy and vm-logins.
#
#   vm-run.sh INSTANCE_ID 'make runtime-ps'
#
# AWS is the AWS CLI command with its profile and Region (make passes it);
# VM_REPO and VM_REPO_URL say where the clone is and where it comes from.
set -euo pipefail

instance=${1:?usage: vm-run.sh INSTANCE_ID COMMAND}
command=${2:?usage: vm-run.sh INSTANCE_ID COMMAND}
: "${VM_REPO:?}" "${VM_REPO_URL:?}"
AWS=${AWS:-aws}
TIMEOUT=${TIMEOUT:-3600}

# What runs on the VM, as root: clone once, then the command as ssm-user (a
# login shell, so it has the docker group). printf %q quotes it for that shell.
script="set -e
if [ ! -d $VM_REPO/.git ]; then
  install -d -o ssm-user -g ssm-user $VM_REPO
  runuser -u ssm-user -- git clone --quiet $VM_REPO_URL $VM_REPO
fi
runuser -l ssm-user -c $(printf '%q' "cd $VM_REPO && $command")"

parameters=$(python3 -c 'import json, sys; print(json.dumps({"commands": [sys.argv[1]], "executionTimeout": [sys.argv[2]]}))' \
  "$script" "$TIMEOUT")
# shellcheck disable=SC2086 # AWS is a command line, split on purpose
id=$($AWS ssm send-command --instance-ids "$instance" --document-name AWS-RunShellScript \
  --comment "make vm-run" --parameters "$parameters" --query Command.CommandId --output text)

echo "Running on $instance: $command"
while :; do
  sleep 5
  # shellcheck disable=SC2086
  status=$($AWS ssm get-command-invocation --command-id "$id" --instance-id "$instance" \
    --query Status --output text 2>/dev/null || echo Pending)
  case "$status" in Pending | InProgress | Delayed) continue ;; esac
  break
done

# Systems Manager keeps the last 24,000 characters of each stream
# shellcheck disable=SC2086
$AWS ssm get-command-invocation --command-id "$id" --instance-id "$instance" \
  --query StandardOutputContent --output text
# shellcheck disable=SC2086
errors=$($AWS ssm get-command-invocation --command-id "$id" --instance-id "$instance" \
  --query StandardErrorContent --output text)
[[ -n "$errors" ]] && echo "$errors" >&2
# shellcheck disable=SC2086
code=$($AWS ssm get-command-invocation --command-id "$id" --instance-id "$instance" \
  --query ResponseCode --output text)
echo "Finished: $status (exit $code)"
exit "$code"
