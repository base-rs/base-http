set -eu
rm -rf ~/cache-lines2; mkdir -p ~/cache-lines2/main ~/cache-lines2/noreuse; cd ~/cache-lines2
tar -xzf ~/cl2-main.tgz -C main; tar -xzf ~/cl2-main.tgz -C noreuse
cp ~/cache-lines/diag.py ~/cache-lines/main/benchmarks/client/results/client-gap-20261124/scripts/compare.sh ~/cache-lines/main/benchmarks/client/results/client-gap-20261124/scripts/perfsum.py .
sed -i 's#cd ~/client-gap#cd ~/cache-lines2#' compare.sh
python3 - <<'PY'
p = "noreuse/crates/client/src/reuse.rs"; s = open(p).read()
a = "        if let Some(cache) = self.cache.upgrade() {\n            // Keep at most one"
assert s.count(a) == 1
s = s.replace(a, "        if let Some(cache) = self.cache.upgrade().filter(|_| false) {\n            // Keep at most one")
open(p, "w").write(s)
PY
grep -n "filter(|_| false)" noreuse/crates/client/src/reuse.rs
for t in main noreuse; do (cd $t/benchmarks/client && cargo build -q --locked --release && echo "$t built"); done
