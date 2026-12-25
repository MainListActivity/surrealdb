S=$1; R=/var/tmp/one; cd $R; ulimit -n 65536; [ -f surreal ] || install -m755 $S/relx/arm64/surreal $R/surreal
setsid $S/tikvarm/tikv-server --pd-endpoints=127.0.0.1:3379 --addr=127.0.0.1:30160 --advertise-addr=127.0.0.1:30160 --status-addr=127.0.0.1:30180 --data-dir=$R/tikv --config=$R/tikv.toml >>tikv.log 2>&1 </dev/null &
echo $! > tikv.pid; echo $! >> pids
