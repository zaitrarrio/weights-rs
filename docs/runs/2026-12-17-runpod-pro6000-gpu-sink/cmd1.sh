# weights-rs's CUDA sink on a RunPod GPU: the ltx25 tree without Gemma
# (26 files, 90.47 GB) from R2 to disk, straight into VRAM, both, and from
# disk into VRAM.
set -u
mkdir -p /root/res
up() { curl -s -X PUT --upload-file "$1" "$2" >/dev/null; }
(while :; do sleep 20; up /root/out.log "$OUT_URL"; done) &
nvidia-smi --query-gpu=name,driver_version,power.limit,memory.total,pcie.link.gen.max,pcie.link.width.max --format=csv,noheader
echo "cpus $(nproc) mem $(free -g | awk '/Mem/{print $2}')G dc ${RUNPOD_DC_ID:-?} disk $(df -h /w | tail -1 | awk '{print $4}') free"
curl -sf -o /w/wg '@GET:weights-gnu@' && chmod +x /w/wg && /w/wg --version
curl -sf -o /root/plan.txt '@GET:plan-service.txt@'
W="/w/wg plan -j 64 --progress 30"
t() { local n=$1; shift; echo "== $n $(date -u +%T)"; local s=$(date +%s.%N); "$@" 2>&1 | grep -vE "cut a slow GET"; local rc=${PIPESTATUS[0]}; echo "ROUND $n wall=$(awk -v a="$s" -v b="$(date +%s.%N)" 'BEGIN{printf "%.1f", b-a}') exit=$rc"; nvidia-smi --query-gpu=memory.used --format=csv,noheader; }
# The plan's destinations are /w/ltx25/...: one tree per round.
to() { sed "s# /w/ltx25/# /w/$1/#" "$2"; }
to a /root/plan.txt > /root/a.txt; to b /root/plan.txt > /root/b.txt
t disk $W /root/a.txt
# Hashes from the disk copy, for plans that carry them.
(cd /w/a && find . -type f | xargs -P 32 -n 1 sha256sum) | sed 's#  \./#  #' > /root/sums.txt
awk 'NR==FNR{h[$2]=$1; next} {k=$3; sub("^/w/ltx25/", "", k); print $0, "sha256=" h[k]}' /root/sums.txt /root/plan.txt > /root/plan-sha.txt
echo "hashes: $(grep -c 'sha256=[0-9a-f]\{64\}' /root/plan-sha.txt) of $(wc -l < /root/plan.txt)"
for x in a b c; do to $x /root/plan-sha.txt > /root/$x-sha.txt; done
t gpu $W /root/b.txt --gpu 0 --no-disk
t gpu-sha $W /root/b-sha.txt --gpu 0 --no-disk
echo "under /w/b: $(find /w/b -type f 2>/dev/null | wc -l) files"
t gpu-disk $W /root/c-sha.txt --gpu 0 --verify-gpu
t disk-to-gpu $W /root/a-sha.txt --gpu 0 --verify-gpu
grep ROUND /root/out.log > /root/res/rounds.txt; up /root/res/rounds.txt '@PUT:res/rounds.txt@'
terminate
