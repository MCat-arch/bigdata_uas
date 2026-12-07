#!/usr/bin/env bash
set -x
/root/venv-nyc/bin/python --version
/root/venv-nyc/bin/pip --version
bash -c 'source /root/venv-nyc/bin/activate; echo "VIRTUAL_ENV=$VIRTUAL_ENV"; which python'
