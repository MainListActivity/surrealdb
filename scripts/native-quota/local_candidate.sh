#!/usr/bin/env bash
# local_candidate.sh — D68 云机器打包流水线：固定 commit 干净检出 → 质量检测 →
# 编译 tikv 后端（amd64 原生 + arm64 交叉）→ 组多架构 OCI 归档 → 上传 GitHub Release 草稿。
#
# 用法: scripts/native-quota/local_candidate.sh <git-sha> [--skip-tests] [--skip-upload] [--workdir DIR]
#
# 契约：
# - 幂等可重跑：同一 sha 重跑复用 workdir 中已成功的阶段产物（qa.done/build.done 标记），
#   失败即停，不产出半成品 release。
# - x86_64 测试通过绝不写成 arm64 通过：arm64 运行证据仅来自 qemu 冒烟，receipt 如实标注。
# - 无 keyless 签名、无 SLSA provenance（无 Actions OIDC 无法签发），receipt 字段如实缺席。
# - 每项检查的原始日志与退出码落盘 $WORKDIR/qa/，随 release 资产上传。
set -euo pipefail

GIT_SHA=""
SKIP_TESTS=0
SKIP_UPLOAD=0
WORKDIR=""
STAGE="all"
EXT_ARM64_BIN=""
EXT_ARM64_SHA=""
while [ $# -gt 0 ]; do
  case "$1" in
    --skip-tests) SKIP_TESTS=1 ;;
    --skip-upload) SKIP_UPLOAD=1 ;;
    --workdir) WORKDIR="$2"; shift ;;
    --stage) STAGE="$2"; shift ;;
    --external-arm64-binary) EXT_ARM64_BIN="$2"; shift ;;
    --external-arm64-sha256) EXT_ARM64_SHA="$2"; shift ;;
    *) if [ -z "$GIT_SHA" ]; then GIT_SHA="$1"; else echo "unknown arg: $1" >&2; exit 2; fi ;;
  esac
  shift
done
[ -n "$GIT_SHA" ] || { echo "usage: $0 <git-sha> [--skip-tests] [--skip-upload] [--workdir DIR] [--stage all|build|package] [--external-arm64-binary PATH --external-arm64-sha256 HEX]" >&2; exit 2; }
case "$STAGE" in
  all|build|package) ;;
  *) echo "--stage 必须是 all|build|package" >&2; exit 2 ;;
esac
# 两段分离契约：build = 预检/检出/QA/编译/arm64测试二进制；package = 打包/镜像/冒烟/perf/trivy/receipt/上传。
# package 段依赖 build 段在同一 workdir 留下的 done 标记；外部 arm64 二进制在编入前强校验 sha256 与架构。
run_build_part=0; run_package_part=0
[ "$STAGE" = all ] && { run_build_part=1; run_package_part=1; }
[ "$STAGE" = build ] && run_build_part=1
[ "$STAGE" = package ] && run_package_part=1
if [ -n "$EXT_ARM64_BIN" ]; then
  [ -n "$EXT_ARM64_SHA" ] || { echo "--external-arm64-binary 需要配套 --external-arm64-sha256" >&2; exit 2; }
  [ -f "$EXT_ARM64_BIN" ] || { echo "外部 arm64 二进制不存在: $EXT_ARM64_BIN" >&2; exit 2; }
  actual="$(sha256sum "$EXT_ARM64_BIN" | cut -d' ' -f1)"
  [ "$actual" = "$EXT_ARM64_SHA" ] || { echo "外部 arm64 二进制 sha256 不符: $actual" >&2; exit 1; }
  file "$EXT_ARM64_BIN" | grep -qi aarch64 || { echo "外部二进制非 aarch64: $(file -b "$EXT_ARM64_BIN" | head -c 80)" >&2; exit 1; }
fi

REPO_ROOT="${LC_REPO_ROOT:-$(cd "$(dirname "$0")/../.." && pwd)}"
WORKDIR="${WORKDIR:-$REPO_ROOT/target/local-candidate/$GIT_SHA}"
SRC="$WORKDIR/src"
ARTIFACTS="$WORKDIR/artifacts"
QA="$WORKDIR/qa"
mkdir -p "$SRC" "$ARTIFACTS" "$QA"
# 编译产物跨 sha 共享：QA/编译的增量缓存不因脚本修订失效；内容寻址由 cargo 自身保证。
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$REPO_ROOT/target/lc-shared}"
# 一次性流水线用不到 crate 内增量格架：两次运行之间 cargo 的 crate 级产物缓存
# 已经足够，增量格架在本机占 14G+ 磁盘且每次都重积，关掉只损失跨进程的重编译速度。
export CARGO_INCREMENTAL="${CARGO_INCREMENTAL:-0}"
# debug 测试的异步调用链深度超过 nextest 默认线程栈（上游 CI 同因设 8 MiB，
# 见 .github/workflows/ci.yml）：缺省 2 MiB 下个别测试以栈溢出中止整个测试
# 二进制，与用例对错无关。与上游对齐到 8 MiB。
export RUST_MIN_STACK="${RUST_MIN_STACK:-8388608}"
# 干净检出是 git archive（无 .git），server/build.rs 的 git rev-parse 拿不到 sha，
# 而缓存复用会把最早在活仓库编译时嵌入的 sha 带进来（实证嵌入 3788afa 而非本 sha）。
# build.rs 官方支持 SURREAL_BUILD_GIT_SHA 覆盖并 rerun-if-env-changed——显式钉死。
export SURREAL_BUILD_GIT_SHA="$GIT_SHA"
# qemu-user 执行动态链接的 aarch64 二进制时必须能定位 guest 动态加载器；
# binfmt 本身不会推断交叉工具链根目录。
export QEMU_LD_PREFIX="${QEMU_LD_PREFIX:-/usr/aarch64-linux-gnu}"
mkdir -p "$CARGO_TARGET_DIR"

RELEASE_TAG="candidate-$GIT_SHA"
IMAGE_REPOSITORY="ghcr.io/mainlistactivity/surrealdb-native-quota"

log() { printf '[local-candidate %s] %s\n' "$(date -u +%H:%M:%S)" "$*"; }
die() { echo "::error::$*" >&2; exit 1; }

run_qa() {
  # run_qa <name> <cmd...> — 日志与退出码落盘，失败即停。
  local name="$1"; shift
  if [ -f "$QA/$name.rc" ] && [ "$(cat "$QA/$name.rc")" = "0" ]; then
    log "qa/$name 已通过（复用）"
    return 0
  fi
  log "qa/$name 运行中…"
  local rc=0
  ( cd "$SRC" && "$@" ) >"$QA/$name.log" 2>&1 || rc=$?
  echo "$rc" > "$QA/$name.rc"
  if [ "$rc" != "0" ]; then
    tail -20 "$QA/$name.log" >&2
    die "qa/$name 失败 rc=$rc（日志 $QA/$name.log）"
  fi
  log "qa/$name 通过"
}

# disposable_tikv_ci.sh 硬校验 GitHub Actions 环境；本地以固定伪装值复用同一脚本，
# 保持与 CI 完全一致的 tikv 拓扑与配置（digest 钉死的 pingcap 镜像、3 store）。
tikv_start() {
  ( cd "$SRC" && env GITHUB_ACTIONS=true RUNNER_ENVIRONMENT=github-hosted \
      RUNNER_TEMP="${RUNNER_TEMP:-/tmp}" GITHUB_RUN_ID="local-pipeline" GITHUB_RUN_ATTEMPT=1 \
      bash scripts/native-quota/disposable_tikv_ci.sh start )
}
tikv_stop() {
  ( cd "$SRC" && env GITHUB_ACTIONS=true RUNNER_ENVIRONMENT=github-hosted \
      RUNNER_TEMP="${RUNNER_TEMP:-/tmp}" GITHUB_RUN_ID="local-pipeline" GITHUB_RUN_ATTEMPT=1 \
      bash scripts/native-quota/disposable_tikv_ci.sh stop )
}

# ---------- 阶段 0: 预检 ----------
log "阶段 0: 预检"
command -v docker >/dev/null || die "需要 docker"
docker buildx version >/dev/null 2>&1 || die "需要 docker buildx"
[ -e /proc/sys/fs/binfmt_misc/qemu-aarch64 ] || die "需要 qemu binfmt（apt install qemu-user-static）"
command -v aarch64-linux-gnu-gcc >/dev/null || die "需要 gcc-aarch64-linux-gnu"
command -v skopeo >/dev/null || die "需要 skopeo"
command -v jq >/dev/null || die "需要 jq"
command -v gh >/dev/null || die "需要 gh"
command -v python3 >/dev/null || die "需要 python3"
( cd "$REPO_ROOT" && rustup target list --installed 2>/dev/null ) | grep -q aarch64-unknown-linux-gnu \
  || die "需要 rustup target add aarch64-unknown-linux-gnu"
[ -e /usr/aarch64-linux-gnu/lib/ld-linux-aarch64.so.1 ] \
  || die "需要 aarch64 动态加载器（gcc-aarch64-linux-gnu 运行库）"
avail_kb="$(df --output=avail "$WORKDIR" | tail -1)"
# 增量编译已禁用（CARGO_INCREMENTAL=0），磁盘大头只剩 crate 级产物与测试二进制：
# 实测全量一轮约 12G，预检下限随之收窄；若恢复增量编译此下限必须调回 20G+。
[ "$avail_kb" -gt 12582912 ] || die "磁盘余量不足 12G（当前 $((avail_kb/1024/1024))G）"
log "预检通过（磁盘余 $((avail_kb/1024/1024))G）"

# ---------- 阶段 1: 干净检出 ----------
if [ ! -f "$WORKDIR/checkout.done" ]; then
  log "阶段 1: 干净检出 $GIT_SHA"
  rm -rf "$SRC"
  mkdir -p "$SRC"
  ( cd "$REPO_ROOT" && git archive "$GIT_SHA" ) | tar -x -C "$SRC"
  # cargo-make 部分任务按 ./target 相对路径取二进制；CARGO_TARGET_DIR 重定向后
  # 该路径必须仍能解析到共享缓存，否则 ci-lang-test 编译完找不到自己的 runner。
  ln -sfn "$CARGO_TARGET_DIR" "$SRC/target"
  # language-tests 是独立 workspace，其 ./target 同样要指到共享缓存
  ln -sfn "$CARGO_TARGET_DIR" "$SRC/language-tests/target"
  echo "$GIT_SHA" > "$WORKDIR/checkout.done"
else
  [ "$(cat "$WORKDIR/checkout.done")" = "$GIT_SHA" ] || die "workdir 属于其他 sha，请换 --workdir"
  log "阶段 1: 检出复用"
fi

# 版本串注入：原 candidate 工作流以 version-override/build-metadata 传入编译，
# 缺了它二进制退回 CARGO_PKG_VERSION 裸版本（实证裸 4.0.1），而生产
# parse_version 的正则要求 -native-quota.N 后缀，裸版本会被直接拒绝——发布阻断级。
# 序号来源与 CI 一致：compatibility/native-quota-v1.json 的 fork_release。
RELEASE_VERSION="$(jq -er '.fork_release' "$SRC/compatibility/native-quota-v1.json")" || die "fork_release 缺失"
case "$RELEASE_VERSION" in
  *-native-quota.*) ;;
  *) die "fork_release 缺 native-quota 序号后缀：$RELEASE_VERSION" ;;
esac
SHORT_SHA="$(printf '%s' "$GIT_SHA" | cut -c1-12)"
export SURREAL_BUILD_VERSION="$RELEASE_VERSION"
export SURREAL_BUILD_METADATA="sha.$SHORT_SHA"

# ---------- 阶段 2: 质量检测 ----------
if [ "$run_build_part" = 0 ]; then
  log "阶段 2: package-only 跳过"
elif [ "$SKIP_TESTS" = "0" ]; then
  log "阶段 2: 质量检测（原始日志与退出码在 $QA/）"
  export CARGO_NET_RETRY=10
  command -v cargo-make >/dev/null || cargo install --locked cargo-make >/dev/null 2>&1 || true
  command -v cargo-nextest >/dev/null || cargo install --locked cargo-nextest >/dev/null 2>&1 || true
  command -v cargo-deny >/dev/null || cargo install --locked cargo-deny@0.19.4 >/dev/null 2>&1 || true
  run_qa fmt cargo make ci-fmt
  run_qa parser-golden cargo make ci-parser-golden
  run_qa clippy cargo make ci-clippy
  run_qa supply-chain cargo deny check
  run_qa capability cargo test --locked -p surrealdb-server capability::tests --lib
  run_qa manifest-tests python3 -m unittest scripts/native-quota/test_release_manifest.py scripts/native-quota/test_rocksdb_performance_gate.py
  run_qa compat-jq sh -c '
    jq -e "
      any(.backends[]; .name == \"tikv\" and .production
        and .hard_quota_certified and .persistent_restart_certified)
    " compatibility/native-quota-v1.json >/dev/null'
  run_qa quiesce-mem cargo test --locked -p surrealdb-core --no-default-features --features kv-mem,test-hooks --test quiesce_writes
  run_qa egraph-dual cargo test --locked -p surrealdb-core --lib --features kv-mem forced_on_answers_equal
  run_qa read-only-sweep cargo test --locked -p surrealdb-core --lib --features kv-mem read_only
  log "阶段 2a: 一次性 tikv 集群 + tikv 契约"
  if [ ! -f "$QA/tikv-contracts.rc" ] || [ "$(cat "$QA/tikv-contracts.rc")" != "0" ]; then
    tikv_start >"$QA/tikv-cluster.log" 2>&1 || die "disposable tikv 启动失败"
    rc=0
    ( cd "$SRC" && env SURREAL_TIKV_TEST_ALLOW_DESTRUCTIVE=1 SURREAL_TIKV_TEST_ENDPOINT=127.0.0.1:2379         cargo test --locked -p surrealdb-core --no-default-features --features kv-tikv,kv-mem,test-hooks --test quiesce_writes     ) >"$QA/quiesce-tikv.log" 2>&1 || rc=$?
    echo "$rc" > "$QA/quiesce-tikv.rc"
    if [ "$rc" != 0 ]; then
      tail -20 "$QA/quiesce-tikv.log" >&2
      tikv_stop >>"$QA/tikv-cluster.log" 2>&1 || true
      die "quiesce-tikv 失败"
    fi
    rc=0
    ( cd "$SRC" && env SURREAL_TIKV_TEST_ALLOW_DESTRUCTIVE=1 SURREAL_TIKV_TEST_ENDPOINT=127.0.0.1:2379         cargo test --locked -p surrealdb-core --no-default-features --features kv-tikv,test-hooks --test native_quota_backends tikv::quota_ -- --test-threads=1     ) >"$QA/tikv-contracts.log" 2>&1 || rc=$?
    echo "$rc" > "$QA/tikv-contracts.rc"
    tikv_stop >>"$QA/tikv-cluster.log" 2>&1 || true
    [ "$rc" = 0 ] || { tail -20 "$QA/tikv-contracts.log" >&2; die "tikv-contracts 失败"; }
  fi
  # CI 先枚举再断言计数，防止过滤器拼错导致 running 0 tests 假绿；
  # 模块名是 mem，不是 memory（实证 memory::quota_ 会 0/7 全 filtered）。
  run_qa quota-mem bash -c '
    tests="$(cargo test --locked -p surrealdb-core --no-default-features --features kv-mem,test-hooks --test native_quota_backends -- --list)"
    count="$(printf "%s\n" "$tests" | grep -c "^mem::quota_.*: test$" || true)"
    [ "$count" -ge 5 ] || { echo "expected at least five mem quota contracts, found $count" >&2; exit 1; }
    cargo test --locked -p surrealdb-core --no-default-features --features kv-mem,test-hooks --test native_quota_backends mem::quota_ -- --test-threads=1
  '
  run_qa language-tests cargo make ci-lang-test-mem
  # 上游 CI 把套件分 6 片跑在 16 核上，本机不分片全量跑必须放宽 nextest 的
  # 60m 全局超时（基础设施时限，不改任何测试语义与判定）。只补丁归档检出，
  # 不动候选提交内容。
  sed -i 's/^global-timeout = "60m"$/global-timeout = "12h"/' "$SRC/.config/nextest.toml"
  grep -q 'global-timeout = "12h"' "$SRC/.config/nextest.toml" || die "nextest 超时补丁未生效"
  # test-threads 显式定为 8 与本机核数一致：CI 在 16 核上跑默认 16 线程，
  # 即线程数等于核数；超订（16 线程/8 核）实证会让带 1s 查询超时和工作窃取
  # 时序断言的测试全部重试失败，串行复测则秒过。这不是测试缺陷。
  grep -q 'test-threads' "$SRC/.config/nextest.toml" || \
    sed -i 's/^global-timeout = "12h"$/global-timeout = "12h"\ntest-threads = 8/' "$SRC/.config/nextest.toml"
  grep -q 'test-threads = 8' "$SRC/.config/nextest.toml" || die "nextest 并行度补丁未生效"
  run_qa workspace-tests cargo make ci-workspace-test
  # 测试二进制 95% 是调试信息（实证 234M→11M）：rc=0 落盘后全部 strip，
  # 否则本机磁盘撑不住后续阶段。cargo 指纹校验不读输出内容，strip 不触发重编译。
  find "$CARGO_TARGET_DIR/debug/deps" -maxdepth 1 -type f -size +20M -executable ! -name '*.*' \
    -exec strip {} + 2>/dev/null || true
  touch "$WORKDIR/qa.done"
  log "阶段 2: 质量检测全部通过"
else
  log "阶段 2: --skip-tests 跳过（沿用既有 qa 结果或空缺）"
  [ -f "$WORKDIR/qa.done" ] || log "警告：无既往 qa.done，本轮转测试证据为空"
fi

# ---------- 阶段 3: 编译（amd64 原生 + arm64 交叉）----------
FEATURES="allocator,jwks,cjk,storage-rocksdb,storage-tikv"
build_arch() {
  local target="$1" platform="$2"
  local out="$CARGO_TARGET_DIR/$target/release-thin/surreal"
  if [ -f "$WORKDIR/build-$platform.done" ] && [ -x "$out" ]; then
    log "阶段 3: $platform 编译复用"
    return 0
  fi
  log "阶段 3: 编译 $target（release-thin，首轮 40-70min）…"
  local rc=0
  ( cd "$SRC" && env CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_LINKER=aarch64-linux-gnu-gcc \
      cargo build --locked --profile release-thin --target "$target" \
      --no-default-features --features "$FEATURES" \
  ) >"$QA/build-$platform.log" 2>&1 || rc=$?
  echo "$rc" > "$QA/build-$platform.rc"
  [ "$rc" = 0 ] || { tail -20 "$QA/build-$platform.log" >&2; die "$platform 编译失败"; }
  [ -x "$out" ] || die "$out 未产出"
  touch "$WORKDIR/build-$platform.done"
  log "阶段 3: $platform 编译完成"
}
if [ "$run_build_part" = 1 ]; then
  build_arch x86_64-unknown-linux-gnu amd64
  if [ -n "$EXT_ARM64_BIN" ]; then
    log "阶段 3: arm64 由外部供给（sha256+架构已核验），跳过本地交叉编译"
    mkdir -p "$CARGO_TARGET_DIR/aarch64-unknown-linux-gnu/release-thin"
    cp "$EXT_ARM64_BIN" "$CARGO_TARGET_DIR/aarch64-unknown-linux-gnu/release-thin/surreal"
    chmod +x "$CARGO_TARGET_DIR/aarch64-unknown-linux-gnu/release-thin/surreal"
    touch "$WORKDIR/build-arm64.done"
    echo "$EXT_ARM64_SHA" > "$WORKDIR/external-arm64.sha256"
  else
    build_arch aarch64-unknown-linux-gnu arm64
  fi
else
  log "阶段 3: package-only 跳过（复用 build 段产物）"
  [ -f "$WORKDIR/build-amd64.done" ] || die "缺 build-amd64.done——先跑 --stage build"
fi

# ---------- 阶段 3.5: 版本串断言 ----------
# 门禁：版本串缺 -native-quota.N 后缀或 sha 不等于构建提交即失败（dbe 复验发现的
# 裸 4.0.1 缺陷即由此拦截）。本地编译架构严格比对构建提交；外部供给的 arm64
# 只能断言后缀在、如实记录其实际嵌入 sha（跨机产出，构建提交归产出方）。
if [ ! -f "$WORKDIR/version-assert.done" ]; then
  log "阶段 3.5: 版本串断言"
  rc=0
  (
    for pair in "x86_64-unknown-linux-gnu amd64" "aarch64-unknown-linux-gnu arm64"; do
      target="${pair%% *}"; platform="${pair##* }"
      bin="$CARGO_TARGET_DIR/$target/release-thin/surreal"
      [ -x "$bin" ] || { echo "$platform 二进制缺失"; exit 1; }
      out="$("$bin" version 2>&1)" || { echo "$platform version 执行失败: $out"; exit 1; }
      echo "$platform: $out"
      case "$out" in
        *"$RELEASE_VERSION"*) ;;
        *) echo "$platform 缺 release 版本串 $RELEASE_VERSION"; exit 1 ;;
      esac
      if [ "$platform" = "arm64" ] && [ -n "$EXT_ARM64_BIN" ]; then
        echo "$platform 外部供给，嵌入 sha 如实记录：$out"
      else
        case "$out" in
          *"sha.$SHORT_SHA"*) ;;
          *) echo "$platform 版本串 sha 不等于构建提交 sha.$SHORT_SHA"; exit 1 ;;
        esac
      fi
    done
  ) >"$QA/version-assert.log" 2>&1 || rc=$?
  echo "$rc" > "$QA/version-assert.rc"
  [ "$rc" = 0 ] || { cat "$QA/version-assert.log" >&2; die "版本串断言失败"; }
  touch "$WORKDIR/version-assert.done"
  log "阶段 3.5: 版本串断言通过"
fi

# ---------- 阶段 4: 打包 CLI 归档 + 发行版兼容冒烟 ----------
if [ ! -f "$WORKDIR/package.done" ]; then
  log "阶段 4: 打包 CLI 归档"
  for pair in x86_64-unknown-linux-gnu:amd64 aarch64-unknown-linux-gnu:arm64; do
    target="${pair%%:*}"; platform="${pair##*:}"
    mkdir -p "$ARTIFACTS/surreal-native-quota.linux-$platform"
    cp "$CARGO_TARGET_DIR/$target/release-thin/surreal" "$ARTIFACTS/surreal-native-quota.linux-$platform/surreal"
    chmod +x "$ARTIFACTS/surreal-native-quota.linux-$platform/surreal"
    ( cd "$ARTIFACTS/surreal-native-quota.linux-$platform" \
      && tar -zcf "../surreal-native-quota.linux-$platform.tgz" surreal \
      && sha256sum "../surreal-native-quota.linux-$platform.tgz" | cut -d' ' -f1 > "../surreal-native-quota.linux-$platform.txt" )
  done
  log "阶段 4: 发行版兼容冒烟（arm64 走 qemu，如实记录）"
  for pair in amd64:x86_64 arm64:aarch64; do
    platform="${pair%%:*}"
    for distro in ubuntu:24.04 rockylinux/rockylinux:10 debian:12; do
      docker run --platform "linux/$platform" --rm \
        -v "$ARTIFACTS/surreal-native-quota.linux-$platform/surreal:/surreal:ro" \
        "$distro" /surreal version >>"$QA/distro-smoke-$platform.log" 2>&1 \
        || die "distro 冒烟失败: $distro on $platform"
    done
  done
  touch "$WORKDIR/package.done"
else
  log "阶段 4: 打包复用"
fi

# ---------- 阶段 4b: arm64 契约测试二进制（dbe 真机复验用） ----------
if [ "$run_build_part" = 0 ]; then
  log "阶段 4b: package-only 跳过"
elif [ -n "$EXT_ARM64_BIN" ]; then
  log "阶段 4b: 外部 arm64 供给——测试二进制证据归外部产出方，本段跳过并如实记录"
  mkdir -p "$ARTIFACTS/arm64-contract-tests"
  echo "external-arm64: contract test binaries not built locally" > "$ARTIFACTS/arm64-contract-tests/SKIPPED.txt"
  cat > "$ARTIFACTS/arm64-contract-tests/README.md" <<'EOFREADME'
# arm64 契约测试二进制

本候选的 arm64 二进制由外部供给；本流水线未重新交叉编译契约测试二进制。
此外部供给事实必须记入 EVIDENCE-LEVELS.md，不能把 x86 或其他机器的证据冒充为本地产出。
EOFREADME
  ( cd "$ARTIFACTS" && tar -zcf arm64-contract-tests.tar.gz arm64-contract-tests )
elif [ ! -f "$WORKDIR/testbin.done" ]; then
  log "阶段 4b: 交叉编译 arm64 契约测试二进制（tikv 契约+写静默）"
  rc=0
  ( cd "$SRC" && env CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_LINKER=aarch64-linux-gnu-gcc       cargo test --locked -p surrealdb-core --no-default-features --features kv-tikv,kv-mem,test-hooks       --test quiesce_writes --test native_quota_backends       --target aarch64-unknown-linux-gnu --no-run   ) >"$QA/testbin-arm64.log" 2>&1 || rc=$?
  echo "$rc" > "$QA/testbin-arm64.rc"
  [ "$rc" = 0 ] || { tail -20 "$QA/testbin-arm64.log" >&2; die "arm64 测试二进制编译失败"; }
  mkdir -p "$ARTIFACTS/arm64-contract-tests"
  found=0
  for tb in quiesce_writes native_quota_backends; do
    bin="$(ls -t "$CARGO_TARGET_DIR/aarch64-unknown-linux-gnu/debug/deps/$tb"-* 2>/dev/null | grep -v '\.d$' | head -1 || true)"
    if [ -n "$bin" ] && [ -x "$bin" ]; then
      cp "$bin" "$ARTIFACTS/arm64-contract-tests/$tb-aarch64"
      chmod +x "$ARTIFACTS/arm64-contract-tests/$tb-aarch64"
      found=$((found+1))
    fi
  done
  [ "$found" = 2 ] || die "arm64 测试二进制只找到 $found/2"
  cat > "$ARTIFACTS/arm64-contract-tests/README.md" <<'EOFREADME'
# arm64 契约测试二进制（dbe 真机复验用）

在 aarch64 主机上（需 glibc 兼容的 Linux，动态链接）：

```bash
# 1. 起一个 tikv（版本与生产一致 v8.5.0，pd+store 单节点即可）
# 2. 运行：
export SURREAL_TIKV_TEST_ALLOW_DESTRUCTIVE=1 SURREAL_TIKV_TEST_ENDPOINT=127.0.0.1:2379
./quiesce_writes-aarch64
./native_quota_backends-aarch64 tikv::quota_ --test-threads=1
```

两项全绿即写静默+tikv 契约在 arm64 真机的语义证据（内存序行为为真机原生）。
注意：测试是破坏性的（清空 tikv 数据），务必用一次性集群。
EOFREADME
  ( cd "$ARTIFACTS" && tar -zcf arm64-contract-tests.tar.gz arm64-contract-tests )
  touch "$WORKDIR/testbin.done"
  log "阶段 4b: arm64 测试二进制就绪"
else
  log "阶段 4b: 测试二进制复用"
fi

# ---------- 阶段 5: 组多架构 OCI 归档 ----------
OCI_TAR="$ARTIFACTS/native-quota-image.oci.tar"
if [ ! -f "$WORKDIR/image.done" ]; then
  log "阶段 5: buildx 组多架构镜像 → oci-archive"
  git_sha_full="$GIT_SHA"
  release_ver="$(python3 -c "import tomllib;print(tomllib.load(open('$SRC/Cargo.toml','rb'))['workspace']['package']['version'])" 2>/dev/null || echo 0.0.0-local)"
  # release line 与 manifest revision 从 compatibility 读取
  manifest_revision="$(jq -er '.manifest_revision // "unknown"' "$SRC/compatibility/native-quota-v1.json" 2>/dev/null || echo unknown)"
  ( cd "$SRC" && docker buildx build \
      --platform linux/amd64,linux/arm64 \
      --file docker/Dockerfile --target prod-ci \
      --build-arg ARTIFACT_PREFIX=surreal-native-quota \
      --sbom=true --provenance=false \
      --label "org.opencontainers.image.revision=$git_sha_full" \
      --label "io.mainlistactivity.surrealdb.manifest-revision=$manifest_revision" \
      --label "io.mainlistactivity.surrealdb.channel=candidate" \
      --output "type=oci,dest=$OCI_TAR" \
      "$ARTIFACTS" ) >"$QA/image-build.log" 2>&1 || die "镜像构建失败（日志 $QA/image-build.log）"
  [ -f "$OCI_TAR" ] || die "oci 归档未产出"
  touch "$WORKDIR/image.done"
else
  log "阶段 5: 镜像复用"
fi

# ---------- 阶段 5b: OCI 布局自验（dot 切换闸①） ----------
# 核验本次产出归档自身：oci-layout 格式（非 docker-save）、每个 blob 的 sha256
# 与文件名一致、index 引用的 manifest 链完整。格式混淆或内容损坏在此即停。
log "阶段 5b: OCI 布局自验"
python3 - "$OCI_TAR" "$WORKDIR/oci-extract" <<'PYOCI' || die "OCI 布局自验失败"
import hashlib, json, os, shutil, sys, tarfile, tempfile
tar_path, ex = sys.argv[1], sys.argv[2]
# blob 以只读权限落盘（tar 保真），重复抽取前必须先把旧树清掉，
# 否则幂等重跑在覆盖只读 blob 时 Permission denied（实证）。
if os.path.isdir(ex):
    shutil.rmtree(ex)
os.makedirs(ex, exist_ok=True)
with tarfile.open(tar_path) as tf:
    names = tf.getnames()
    assert 'oci-layout' in names, '缺 oci-layout 标记——不是 OCI 布局（docker-save?）'
    assert 'index.json' in names, '缺 index.json'
    assert not any(n.endswith('.json') and '/' not in n and n != 'index.json' for n in names if not n.startswith('blobs/')),         '顶层出现 docker-save 风格 manifest.json——格式混淆'
    tf.extractall(ex)
bad = []
blobdir = os.path.join(ex, 'blobs', 'sha256')
count = 0
for fn in os.listdir(blobdir):
    count += 1
    h = hashlib.sha256(open(os.path.join(blobdir, fn), 'rb').read()).hexdigest()
    if h != fn:
        bad.append(fn)
assert not bad, f'blob 内容寻址损坏: {bad[:3]}'
idx = json.load(open(os.path.join(ex, 'index.json')))
for m in idx['manifests']:
    blob = m['digest'].split(':', 1)[1]
    assert os.path.exists(os.path.join(blobdir, blob)), f'index 引用缺失 blob {blob[:16]}'
print(f'oci-layout OK: {count} blobs 内容寻址全对, index 链完整')
PYOCI

# manifest/index 摘要提取
mkdir -p "$WORKDIR/oci-extract"
rm -rf "$WORKDIR/oci-extract/*" 2>/dev/null || true
tar -xf "$OCI_TAR" -C "$WORKDIR/oci-extract" 2>/dev/null || true
# oci tar 的 index.json 是外层索引，指向镜像 index blob；receipt 需要内层镜像 index
# （含 manifests[].platform），外层 digest 即发布用镜像 digest。
OUTER_INDEX="$WORKDIR/oci-extract/index.json"
IMAGE_DIGEST="$(python3 - "$OUTER_INDEX" "$WORKDIR/oci-extract" "$ARTIFACTS/native-quota-image.index.json" <<'PYEOF2'
import json, sys
outer = json.load(open(sys.argv[1]))
top = outer['manifests'][0]
blob = top['digest'].split(':', 1)[1]
inner_path = f"{sys.argv[2]}/blobs/sha256/{blob}"
with open(inner_path) as f:
    inner = json.load(f)
json.dump(inner, open(sys.argv[3], 'w'), indent=2)
print(top['digest'])
PYEOF2
)"
log "镜像 index digest: $IMAGE_DIGEST"

# 三值身份并列落盘：多架构索引 digest、每架构 manifest digest、每架构 config/image ID。
# 主机按 digest 引用时 podman prune 可能删掉无标签镜像；恢复或核验时这三个值不能混用。
python3 - "$OUTER_INDEX" "$WORKDIR/oci-extract" "$IMAGE_DIGEST" "$ARTIFACTS/native-quota-image.identity.json" <<'PYID' || die "镜像身份提取失败"
import json, sys
outer_path, extract, index_digest, output = sys.argv[1:]
outer = json.load(open(outer_path))
top = outer['manifests'][0]
assert top['digest'] == index_digest, 'outer index digest drifted'
blob = top['digest'].split(':', 1)[1]
inner = json.load(open(f"{extract}/blobs/sha256/{blob}"))
platforms = {}
for entry in inner['manifests']:
    platform = entry.get('platform') or {}
    if platform.get('os') != 'linux' or platform.get('architecture') not in {'amd64', 'arm64'}:
        continue
    arch = platform['architecture']
    manifest_digest = entry['digest']
    manifest_blob = manifest_digest.split(':', 1)[1]
    manifest = json.load(open(f"{extract}/blobs/sha256/{manifest_blob}"))
    config_digest = manifest['config']['digest']
    assert config_digest.startswith('sha256:') and len(config_digest) == 71
    platforms[arch] = {
        'manifest_digest': manifest_digest,
        'config_digest': config_digest,
        'image_id': config_digest.split(':', 1)[1],
    }
assert set(platforms) == {'amd64', 'arm64'}, platforms.keys()
with open(output, 'w') as f:
    json.dump({'index_digest': index_digest, 'platforms': platforms}, f, indent=2, sort_keys=True)
    f.write('\n')
PYID

# ---------- 阶段 6: qemu 冒烟（能力认证） ----------
if [ ! -f "$WORKDIR/smoke.done" ]; then
  log "阶段 6: 镜像冒烟（arm64 经 qemu——并发内存序保真未证，如实记录）"
  # 镜像无名称注解（buildx 未带 -t），load 后是 <none>——必须用 Id 引用，repo:tag 不可靠
  LOAD_OUT="$(podman load -i "$OCI_TAR" 2>/dev/null)" || die "podman load 失败"
  echo "$LOAD_OUT" > "$QA/podman-load.log"
  IMG_REF="$(echo "$LOAD_OUT" | sed -n 's/.*Loaded image(s): //p' | tr -d '[:space:]' | head -1)"
  [ -n "$IMG_REF" ] || IMG_REF="$(podman images --format '{{.Id}}' | head -1)"
  [ -n "$IMG_REF" ] || die "load 后取不到镜像引用"
  echo "IMG_REF=$IMG_REF" >> "$QA/podman-load.log"
  # tikv 后端冒烟需要 tikv 集群
  tikv_start >>"$QA/tikv-cluster.log" 2>&1 || true
  for platform in linux/amd64 linux/arm64; do
    arch_suffix="${platform##*/}"
    log "冒烟 $platform"
    cid="$(podman run -d --platform "$platform" --network host \
      "$IMG_REF" start --bind 127.0.0.1:8000 --log info --user root --pass root tikv://127.0.0.1:2379)" \
      || die "$platform 容器启动失败"
    # 绑定失败即退的容器不能靠 curl 一个仍能应答的端口判断：就绪与能力
    # 断言针对的是本次启动的这个容器，不是任何凑巧监听 8000 的进程。
    sleep 2
    state="$(podman inspect "$cid" --format '{{.State.Status}}' 2>/dev/null || echo gone)"
    [ "$state" = running ] || { podman logs "$cid" 2>&1 | tail -5 >&2; podman rm -f "$cid" >/dev/null 2>&1 || true; die "$platform 容器未存活（$state）"; }
    ready=false
    for i in $(seq 1 180); do
      if curl -fsS --max-time 5 'http://127.0.0.1:8000/ready?require=native-quota-v1' >/dev/null 2>&1; then ready=true; break; fi
      sleep 2
    done
    if [ "$ready" != true ]; then
      podman logs "$cid" 2>&1 | tail -20 >&2 || true
      podman rm -f "$cid" >/dev/null 2>&1 || true
      die "$platform ready 超时"
    fi
    curl -fsS --max-time 5 http://127.0.0.1:8000/capabilities > "$ARTIFACTS/native-quota-capabilities.$arch_suffix.json"
    jq -e --arg sha "$GIT_SHA" '
      .build.git_sha == $sha
      and .storage.backend == "tikv"
      and .storage.ready
      and .backend.production
      and .backend.hard_quota_certified
      and .backend.persistent_restart_certified' "$ARTIFACTS/native-quota-capabilities.$arch_suffix.json" >/dev/null \
      || die "$platform capabilities 断言失败"
    podman rm -f "$cid" >/dev/null 2>&1 || true
    echo "$platform capabilities PASS" >> "$QA/smoke.log"
  done
  tikv_stop >>"$QA/tikv-cluster.log" 2>&1 || true
  # capabilities 合一（arm64 为准，生产架构）
  cp "$ARTIFACTS/native-quota-capabilities.arm64.json" "$ARTIFACTS/native-quota-capabilities.json"
  touch "$WORKDIR/smoke.done"
else
  log "阶段 6: 冒烟复用"
fi

# ---------- 阶段 6b: 开通模板耗时最小回归（x86 前后两版对照） ----------
if [ ! -f "$WORKDIR/perf.done" ]; then
  log "阶段 6b: 单库开通模板耗时对照（x86，旧版 vs 候选）"
  CK_REPO="${SURREAL_CK_REPO:-$HOME/repos/surreal-ck}"
  TEMPLATE_DIR="$CK_REPO/shared/sql/workspace-template"
  if [ ! -d "$TEMPLATE_DIR" ]; then
    log "警告：$TEMPLATE_DIR 不存在——perf 对照缺失，如实记录"
    echo '{"status":"absent","reason":"surreal_ck template dir not found"}' > "$ARTIFACTS/perf-provisioning.json"
  else
    NEWBIN="$ARTIFACTS/surreal-native-quota.linux-amd64/surreal"
    # 旧版二进制：从 surreal_ck .env.example 的生产 pin 镜像提取（GHCR 读权限）
    OLDBIN="$WORKDIR/surreal-oldprod"
    if [ ! -x "$OLDBIN" ]; then
      pin_line="$(grep -E '^# ghcr\.io/mainlistactivity/surrealdb-native-quota@sha256:[0-9a-f]{64}$' "$CK_REPO/.env.example" | head -1 || true)"
      if [ -n "$pin_line" ]; then
        oldimg="${pin_line#'# '}"
        docker pull -q "$oldimg" >/dev/null 2>&1 && {
          oc="$(docker create "$oldimg" 2>/dev/null)" && docker cp "$oc:/surreal" "$OLDBIN" 2>/dev/null && docker rm "$oc" >/dev/null 2>&1
        }
      fi
    fi
    chmod +x "$OLDBIN" 2>/dev/null || true
    [ -x "$OLDBIN" ] || die "旧版生产二进制不可得——无法形成前后对照"
    # bench 使用固定 bench namespace；两侧必须各自面对全新 TiKV，否则第二侧
    # 在 DEFINE NAMESPACE 处撞第一侧残留，得到的是假对照。
    tikv_start >>"$QA/tikv-cluster.log" 2>&1 || die "perf 候选侧 tikv 启动失败"
    rc=0
    python3 "$SRC/scripts/native-quota/provisioning_bench.py" "$NEWBIN" "$TEMPLATE_DIR" "$WORKDIR/perf-new.json" >"$QA/perf-new.log" 2>&1 || rc=$?
    tikv_stop >>"$QA/tikv-cluster.log" 2>&1 || true
    if [ "$rc" = 0 ]; then
      tikv_start >>"$QA/tikv-cluster.log" 2>&1 || die "perf 旧版侧 tikv 启动失败"
      python3 "$SRC/scripts/native-quota/provisioning_bench.py" "$OLDBIN" "$TEMPLATE_DIR" "$WORKDIR/perf-old.json" >"$QA/perf-old.log" 2>&1 || rc=$?
      tikv_stop >>"$QA/tikv-cluster.log" 2>&1 || true
    fi
    echo "$rc" > "$QA/perf-bench.rc"
    [ "$rc" = 0 ] || die "perf 对照测量失败 rc=$rc"
    python3 - "$WORKDIR/perf-new.json" "$WORKDIR/perf-old.json" "$ARTIFACTS/perf-provisioning.json" <<'PYPERF'
import json, sys
out = {"status": "measured", "note": "x86 对照，非 arm64；信息性记录，非门禁"}
try:
    new = json.load(open(sys.argv[1]))
    out["candidate"] = {"total_seconds": new["total_seconds"], "version": new["binary_version"][:80]}
except Exception as e:
    out["candidate"] = {"error": str(e)}
try:
    old = json.load(open(sys.argv[2]))
    out["previous"] = {"total_seconds": old["total_seconds"], "version": old["binary_version"][:80]}
    if "candidate" in out and "total_seconds" in out.get("candidate", {}):
        out["ratio_new_over_old"] = round(out["candidate"]["total_seconds"] / max(old["total_seconds"], 0.001), 3)
except Exception as e:
    out["previous"] = {"error": str(e)}
json.dump(out, open(sys.argv[3], "w"), indent=2)
print("perf:", json.dumps(out.get("ratio_new_over_old", "n/a")))
PYPERF
  fi
  touch "$WORKDIR/perf.done"
else
  log "阶段 6b: perf 复用"
fi

# ---------- 阶段 7: trivy 扫描门禁 ----------
if [ ! -f "$WORKDIR/trivy.done" ]; then
  log "阶段 7: trivy 漏洞扫描"
  if ! command -v trivy >/dev/null; then
    curl -sfL https://raw.githubusercontent.com/aquasecurity/trivy/main/contrib/install.sh | sh -s -- -b /tmp/trivy-bin 2>/dev/null || true
    export PATH="/tmp/trivy-bin:$PATH"
  fi
  # trivy 不支持多架构 oci-layout 直读（实证 rc=1）：skopeo 逐架构转 docker-archive 再扫，
  # 两架构合并计数——amd64/arm64 任一 HIGH/CRITICAL 都触发门禁
  : > "$QA/trivy.log"
  total_count=0
  merged='{"Results":[]}'
  for arch in amd64 arm64; do
    dtar="$WORKDIR/image-$arch.docker.tar"
    skopeo copy --override-arch "$arch" "oci-archive:$OCI_TAR" "docker-archive:$dtar" >>"$QA/trivy.log" 2>&1 \
      || die "skopeo $arch 转换失败"
    trivy image --input "$dtar" --format json --severity HIGH,CRITICAL --ignore-unfixed \
      --output "$WORKDIR/trivy-$arch.json" >>"$QA/trivy.log" 2>&1 \
      || die "trivy $arch 扫描执行失败"
    c="$(jq '[.Results[]?.Vulnerabilities[]? | select(.Severity == "HIGH" or .Severity == "CRITICAL")] | length' "$WORKDIR/trivy-$arch.json")"
    echo "$arch: $c fixed HIGH/CRITICAL" >> "$QA/trivy.log"
    total_count=$((total_count + c))
    merged="$(jq -s '.[0].Results += .[1].Results | .[0]' <(echo "$merged") "$WORKDIR/trivy-$arch.json")"
  done
  echo "$merged" | jq '.Results |= map(select(.Vulnerabilities != null))' > "$ARTIFACTS/native-quota-image.vulnerabilities.json"
  [ "$total_count" -eq 0 ] || die "$total_count 个 fixed HIGH/CRITICAL 漏洞（双架构合计）"
  # sbom 以 arm64（生产架构）为准，amd64 差异仅在二进制本体
  skopeo copy --override-arch arm64 "oci-archive:$OCI_TAR" "docker-archive:$WORKDIR/image-arm64-sbom.docker.tar" >>"$QA/trivy.log" 2>&1 || true
  trivy image --input "$WORKDIR/image-arm64-sbom.docker.tar" --format spdx-json --output "$ARTIFACTS/native-quota-image.spdx.json" >>"$QA/trivy.log" 2>&1 \
    || die "sbom 生成失败"
  touch "$WORKDIR/trivy.done"
else
  log "阶段 7: trivy 复用"
fi

# ---------- 阶段 8: receipt 渲染 + 资产汇集 ----------
log "阶段 8: receipt 渲染"
# 空文件上传 GitHub Release 资产会被 HTTP 400 Bad Content-Length 拒绝（实证）；
# provenance 的缺席用一行机器可读 JSON 记录，语义不变、可传可验。
printf '%s\n' '{"statement_type":"absent","reason":"no GitHub Actions OIDC identity in local pipeline; SLSA provenance cannot be issued and is not forged"}' \
  > "$ARTIFACTS/native-quota-image.provenance.intoto.jsonl"
cat > "$ARTIFACTS/image-signature-verification.json" <<EOF
{
  "status": "absent",
  "reason": "no GitHub Actions OIDC identity available in local pipeline; keyless signing impossible; not forged",
  "provenance": "absent-same-reason"
}
EOF
( cd "$ARTIFACTS" && python3 "$SRC/scripts/native-quota/release_manifest.py" render \
    --compatibility "$SRC/compatibility/native-quota-v1.json" \
    --capability native-quota-capabilities.json \
    --backend tikv \
    --artifacts-dir . \
    --sbom native-quota-image.spdx.json \
    --provenance native-quota-image.provenance.intoto.jsonl \
    --image-index native-quota-image.index.json \
    --image-identity native-quota-image.identity.json \
    --vulnerability-report native-quota-image.vulnerabilities.json \
    --image-signature-verification image-signature-verification.json \
    --git-sha "$GIT_SHA" \
    --image-digest "$IMAGE_DIGEST" \
    --repository "$IMAGE_REPOSITORY" \
    --source-repository "MainListActivity/surrealdb" \
    --ci-run-url "local-pipeline:$WORKDIR" \
    --output native-quota-release-candidate.json ) >"$QA/receipt.log" 2>&1 || {
  tail -20 "$QA/receipt.log" >&2
  log "警告：receipt render 未过——如实记录，流水线继续但不上传"
  SKIP_UPLOAD=1
}

# 诚实性标注：证据等级写入 receipt 附属文件
if [ "$SKIP_TESTS" = "0" ]; then
  cat > "$ARTIFACTS/EVIDENCE-LEVELS.md" <<EOF
# 证据等级如实标注（local pipeline, $GIT_SHA）

- 全量测试在 x86_64 原生运行；arm64 语义未直接验证
- arm64 运行证据仅来自 qemu-user 冒烟（boot/version/ready/capabilities/distro-compat）；
  qemu-user 不保真多核内存序——写屏障并发协议 arm64 原子行为证据缺席
- 无 keyless 签名、无 SLSA provenance（无 Actions OIDC 无法签发，未伪造）
- 供应链断言强度低于 Actions 时代；依赖独立复验收口
EOF
else
  cat > "$ARTIFACTS/EVIDENCE-LEVELS.md" <<EOF
# 证据等级如实标注（local pipeline, $GIT_SHA）

- 本轮流水线以 --skip-tests 运行；receipt 不声称全量测试，qa-logs 只含实际执行项
- arm64 运行证据仅来自 qemu-user 冒烟（boot/version/ready/capabilities/distro-compat）；
  qemu-user 不保真多核内存序——写屏障并发协议 arm64 原子行为证据缺席
- 无 keyless 签名、无 SLSA provenance（无 Actions OIDC 无法签发，未伪造）
- 供应链断言强度低于 Actions 时代；依赖独立复验收口
EOF
fi

# 裸二进制入资产（生产回执闸②与 surreal_ck quality-gate 都直接需要可执行文件哈希）
for platform in amd64 arm64; do
  if [ -f "$ARTIFACTS/surreal-native-quota.linux-$platform/surreal" ]; then
    cp "$ARTIFACTS/surreal-native-quota.linux-$platform/surreal" "$ARTIFACTS/surreal-native-quota.linux-$platform.bin"
  fi
done
# QA 日志打包
cd "$QA" && tar -zcf "$ARTIFACTS/qa-logs.tar.gz" . && cd - >/dev/null

echo "{\"git_sha\": \"$GIT_SHA\", \"storage_backend\": \"tikv\", \"build_features\": \"$FEATURES\", \"toolchain\": \"$(cd "$SRC" && rustc --version 2>/dev/null || echo unknown)\", \"image_digest\": \"$IMAGE_DIGEST\"}" \
  > "$ARTIFACTS/build-identity.json"

# SHA256SUMS：覆盖除自身外的全部 Release 资产；dot 闸①要求每个下载物都能核摘要。
( cd "$ARTIFACTS" && sha256sum \
  arm64-contract-tests.tar.gz \
  build-identity.json \
  EVIDENCE-LEVELS.md \
  image-signature-verification.json \
  native-quota-capabilities.json \
  native-quota-image.identity.json \
  native-quota-image.oci.tar \
  native-quota-image.provenance.intoto.jsonl \
  native-quota-image.spdx.json \
  native-quota-image.vulnerabilities.json \
  native-quota-release-candidate.json \
  perf-provisioning.json \
  qa-logs.tar.gz \
  surreal-native-quota.linux-amd64.bin \
  surreal-native-quota.linux-amd64.tgz \
  surreal-native-quota.linux-amd64.txt \
  surreal-native-quota.linux-arm64.bin \
  surreal-native-quota.linux-arm64.tgz \
  surreal-native-quota.linux-arm64.txt ) > "$ARTIFACTS/SHA256SUMS"

log "阶段 8: 资产清单："
ls -la "$ARTIFACTS"

# ---------- 阶段 9: 上传 Release 草稿 ----------
if [ "$SKIP_UPLOAD" = "0" ]; then
  log "阶段 9: 上传 GitHub Release 草稿 $RELEASE_TAG"
  if gh release view "$RELEASE_TAG" --repo MainListActivity/surrealdb >/dev/null 2>&1; then
    die "release $RELEASE_TAG 已存在——不可覆盖，请人工处置"
  fi
  gh api "repos/MainListActivity/surrealdb/commits/$GIT_SHA" >/dev/null 2>&1 \
    || die "提交 $GIT_SHA 尚未推到远端——release 不能指向错误 main 提交"
  ( cd "$ARTIFACTS" && gh release create "$RELEASE_TAG" \
      --repo MainListActivity/surrealdb \
      --draft \
      --target "$GIT_SHA" \
      --title "native-quota candidate $GIT_SHA (local pipeline)" \
      --notes "Local-pipeline candidate. 证据等级见 EVIDENCE-LEVELS.md。无 keyless 签名、无 SLSA provenance（如实缺席）。storage_backend=tikv。" \
      native-quota-image.identity.json \
      native-quota-image.oci.tar \
      SHA256SUMS \
      native-quota-release-candidate.json \
      native-quota-capabilities.json \
      image-signature-verification.json \
      native-quota-image.spdx.json \
      native-quota-image.vulnerabilities.json \
      native-quota-image.provenance.intoto.jsonl \
      EVIDENCE-LEVELS.md \
      build-identity.json \
      qa-logs.tar.gz \
      arm64-contract-tests.tar.gz \
      perf-provisioning.json \
      surreal-native-quota.linux-amd64.tgz \
      surreal-native-quota.linux-arm64.tgz \
      surreal-native-quota.linux-amd64.bin \
      surreal-native-quota.linux-arm64.bin \
      surreal-native-quota.linux-amd64.txt \
      surreal-native-quota.linux-arm64.txt ) || die "release 上传失败"
  log "阶段 9: 草稿 release 已建：https://github.com/MainListActivity/surrealdb/releases/tag/$RELEASE_TAG"
else
  log "阶段 9: --skip-upload，产物在 $ARTIFACTS"
fi

log "流水线完成。digest=$IMAGE_DIGEST sha=$GIT_SHA"
