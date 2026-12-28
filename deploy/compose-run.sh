#!/usr/bin/env bash
# Stable entry point copied into /opt/tle-gf/service-run.sh at cutover.
set -eu
export HOME=/home/ubuntu
cd /opt/tle-gf
exec /usr/bin/python3 -I .service/compose_supervisor.py run
