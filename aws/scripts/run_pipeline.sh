#!/usr/bin/env bash
# Start the AWS pipeline (Step Functions) for a range of months and wait for the result.
#   ./run_pipeline.sh 2024-01 2024-03      # backfill Jan-Mar 2024
#   ./run_pipeline.sh 2024-05              # a single month
set -euo pipefail

START="${1:?usage: run_pipeline.sh YYYY-MM [YYYY-MM]}"
END="${2:-$START}"
cd "$(dirname "$0")/../terraform"
ARN="$(terraform output -raw state_machine_arn)"

# Build {"months":[{"year":"2024","month":"01"}, ...]}
MONTHS=$(python3 - "$START" "$END" <<'PY'
import json, sys
(sy, sm), (ey, em) = (map(int, a.split("-")) for a in sys.argv[1:3])
months, y, m = [], sy, sm
while (y, m) <= (ey, em):
    months.append({"year": f"{y:04d}", "month": f"{m:02d}"})
    y, m = (y + 1, 1) if m == 12 else (y, m + 1)
print(json.dumps({"months": months}))
PY
)

NAME="run-$(date +%Y%m%d-%H%M%S)"
EXEC_ARN=$(aws stepfunctions start-execution --state-machine-arn "$ARN" \
  --name "$NAME" --input "$MONTHS" --query executionArn --output text)
echo "Started $NAME for $START..$END"
echo "Watch it: https://console.aws.amazon.com/states/home#/v2/executions/details/$EXEC_ARN"

while true; do
  STATUS=$(aws stepfunctions describe-execution --execution-arn "$EXEC_ARN" --query status --output text)
  [[ "$STATUS" != "RUNNING" ]] && break
  printf '.'; sleep 30
done
echo; echo "Finished: $STATUS"
[[ "$STATUS" == "SUCCEEDED" ]]
