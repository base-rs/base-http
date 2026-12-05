cd ~/cache-lines
for impl in base-open hyper; do
  n=$(python3 -c "import json;print(json.load(open('stores/$impl.json'))['server']['requests'])")
  echo "# $impl: retired stores sampled every 1009, by whether they hit L1; $n server requests"
  perf report -i stores/$impl.data --stdio --mem-mode -s mem -F overhead,sample,mem 2>/dev/null | grep -v "^#" | grep -v "^$" | awk -v n=$n '{printf "%8.1f per response  %s\n", $2*1009/n, $0}'
done
