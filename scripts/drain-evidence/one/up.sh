#!/bin/bash
# up.sh <S> <regionMB> : one PD, one TiKV, one surreal (6 GB cap) on 28099
S=$1; MB=$2; IV=${3:-60s}; BINARY=${4:-$1/relx/arm64/surreal}; R=/var/tmp/one; for p in $(cat $R/pids 2>/dev/null); do kill -9 $p 2>/dev/null; done; systemctl reset-failed sone 2>/dev/null; systemctl stop sone 2>/dev/null
rm -rf $R; mkdir -p $R; cd $R; install -m755 $BINARY $R/surreal; ulimit -n 65536
printf 'lease = 10\n[schedule]\nmax-merge-region-size = 0\nmax-merge-region-keys = 0\n[replication]\nmax-replicas = 1\n' > pd.toml
cat > tikv.toml <<T
memory-usage-limit = "2GB"
[storage]
scheduler-worker-pool-size = 2
[storage.block-cache]
capacity = "256MB"
[rocksdb]
max-open-files = 1024
[raftdb]
max-open-files = 1024
[raftstore]
raft-entry-max-size = "32MB"
split-region-check-tick-interval = "1s"
[coprocessor]
region-max-size = "$(awk -v m=$MB "BEGIN{printf \"%d\", m*2048}")KB"
region-split-size = "$(awk -v m=$MB "BEGIN{printf \"%d\", m*1024}")KB"
[memory]
enable-heap-profiling = false
enable-thread-exclusive-arena = false
T
setsid $S/tikvarm/pd-server --name=pd1 --data-dir=$R/pd --config=$R/pd.toml --client-urls=http://127.0.0.1:3379 --peer-urls=http://127.0.0.1:3380 --initial-cluster=pd1=http://127.0.0.1:3380 >pd.log 2>&1 </dev/null & echo $! > pids
sleep 4; bash $S/one/tikv.sh $S; sleep 8
systemd-run --unit=sone -p MemoryMax=6G -p MemorySwapMax=0 -p Restart=always -p RestartSec=2 -p LimitNOFILE=65536 -p SELinuxContext= -E SURREAL_QUOTA_WRITE_FENCE_DRAIN=true -E SURREAL_TIKV_ASYNC_COMMIT=false -E SURREAL_TIKV_LOCK_CLEANUP_INTERVAL=$IV -E SURREAL_TIKV_GRPC_MAX_ENCODING_MESSAGE_SIZE=16777216 -E SURREAL_TIKV_GRPC_MAX_DECODING_MESSAGE_SIZE=16777216 -E SURREAL_TIKV_MUTATION_SIZE_LIMIT=16777216 /bin/bash -c "exec $R/surreal start --no-banner --log warn --user root --pass root --bind 127.0.0.1:28099 --allow-all tikv://127.0.0.1:3379 >>$R/fork.log 2>&1" 2>&1
for i in $(seq 1 60); do curl -fs http://127.0.0.1:28099/health && { echo READY $i; break; }; sleep 1; done
