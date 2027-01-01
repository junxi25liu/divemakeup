#!/bin/bash
set -eu
DIVE_BENCH=1 exec /bin/bash "$(dirname "$0")/start.command" "$@"
