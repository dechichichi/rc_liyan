#!/bin/sh
set -eu
if [ "$#" -ne 1 ]; then echo "usage: $0 TARGET_FILE" >&2; exit 64; fi
cp "$(dirname "$0")/BASELINE_FILE" "$1"
printf 'restored design_answers=implicit\n'
