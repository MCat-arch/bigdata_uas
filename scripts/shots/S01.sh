#!/usr/bin/env bash
# S01 — OS, Python, Java, CPU/RAM/disk
set -x
uname -a
cat /etc/os-release | head -n 3
python3 --version
java -version
nproc
free -h
df -h /mnt/d
