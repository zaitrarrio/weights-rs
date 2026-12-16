#!/bin/bash
set -u
cd /opt/xb
command -v nvidia-smi >/dev/null && nvidia-smi --query-gpu=name,driver_version --format=csv,noheader
echo "cpus $(nproc) mem $(free -g | awk '/Mem/{print $2}')G dc ${RUNPOD_DC_ID:-?}"
./weights --version; ./weights-new --version
python3 -u /opt/xb/driver.py
