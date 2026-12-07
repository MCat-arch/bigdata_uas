#!/usr/bin/env bash
set -x
cd /mnt/d/nyc-property-xgboost
tail -n 18 results/logs/final_training.log | grep -v -E "WARN|INFO|log4j"
ls models/
ls models/final_xgboost_spark | head -n 8
