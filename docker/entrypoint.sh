#!/bin/sh
# Apply pending run-tracking migrations, then run the dataflow CLI with the given arguments.
set -eu
alembic upgrade head
exec dataflow "$@"
