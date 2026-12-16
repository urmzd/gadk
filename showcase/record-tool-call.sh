#!/bin/sh
# Run the offline tool call before starting the recorder.
set -eu

cd "$(dirname "$0")/.."
capture=$(mktemp)
trap 'rm -f "$capture"' EXIT
printf '\033[38;2;177;207;153m$\033[0m go run ./examples/quickstart/offline\n\n' > "$capture"
go run ./examples/quickstart/offline >> "$capture"
HUMAGEN_TOOL_CALL_CAPTURE="$capture" anyshot run --scene agent-basic
