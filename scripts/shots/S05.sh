#!/usr/bin/env bash
set -x
cd /mnt/d/nyc-property-xgboost
/root/venv-nyc/bin/python src/smoke_test.py 2>&1 | grep -v -E "WARN|INFO|log4j"
