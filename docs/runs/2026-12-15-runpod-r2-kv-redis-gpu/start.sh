#!/bin/bash
# GPU pod: wait for the secret config in KV, then run the driver.
set -u
cd /opt/xb
until curl -sf -H "Authorization: Bearer $XB_TOKEN" "$XB_KV/k/cfg" -o cfg.tgz; do sleep 10; done
umask 077; tar xzf cfg.tgz -C /opt/xb
command -v nvidia-smi >/dev/null && nvidia-smi --query-gpu=name,driver_version --format=csv,noheader
python3 -c "import torch; print('torch', torch.__version__, torch.cuda.is_available())"
python3 -u /opt/xb/driver.py
