#!/usr/bin/env bash
set -x
cd /mnt/d/nyc-property-xgboost
echo "== data/output =="
find data/output -maxdepth 2 -type f | sort
echo "== models =="
du -sh models/*/
echo "== results/figures =="
ls results/figures
