#!/bin/sh
# Also used by the morning and catch-up schedules. The Python runner locks each slot.
set -eu
cd /data/fmdata
exec /usr/bin/nice -n 12 /usr/bin/python3 -m scripts.consensus_patrol_run --live
