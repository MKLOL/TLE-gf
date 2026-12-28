#!/usr/bin/env bash
# Install together with a reviewed, stable copy of restart_supervisor.py.
set -eu
export HOME=/home/ubuntu
cd /opt/tle-gf
exec .venv/bin/python -I .service/restart_supervisor.py
