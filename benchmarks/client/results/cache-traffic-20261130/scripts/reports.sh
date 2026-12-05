# Regenerate the text reports from the recordings.
cd ~/cache-lines
mkdir -p reports
for impl in base-open hyper; do
  n=$(python3 -c "import json;print(json.load(open('out/$impl.json'))['server']['requests'])")
  {
    echo "# $impl: retired loads that missed L1 and that hit the fill buffer, each sampled every 2003, by mapping of the data address; $n server requests"
    perf report -i out/$impl.data --stdio --no-children -g none --mem-mode -s dso_daddr -F overhead,sample,dso_daddr 2>/dev/null | grep -E "^# Samples|%"
  } > reports/$impl-l1-miss-mappings.txt
  python3 sections.py $impl > reports/$impl-l1-miss-image-sections.txt
  perf report -i out/$impl.data --stdio --no-children -g none -s type --percent-limit 1 2>/dev/null | grep -v "^$" | cut -c1-220 > reports/$impl-data-types.txt
done
python3 rfo2.py > reports/rfo-and-fills-by-function.txt
ls -la reports | cut -c25-
