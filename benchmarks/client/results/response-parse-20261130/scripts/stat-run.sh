cd ~/response-parse/scripts
flock /tmp/base-benchmark-host.lock bash stat.sh
echo "stat exit $?"
ls out
tail -3 out-tls-c32.log
