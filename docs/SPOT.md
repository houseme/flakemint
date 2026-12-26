# 512 MiB Spot 真机功能验证

2026-12-26 使用一台上海 B 区可用的最小规格阿里云 ECS 抢占式实例，验证 FlakeMint 0.1.0
开发版的完整 ID 游标及 `finalize_with_clock`。8 个程序的 146 个常规测试和 3 个标记为
忽略的压力测试全部通过。混合压测在两个引擎各运行一次，合计 149 个不同测试项、150 次执行。

## 环境与范围

| 项目 | 本次记录 |
| --- | --- |
| 规格 | `ecs.t5-lc2m1.nano`，1 vCPU、512 MiB，无公网 IP |
| 系统 | Debian 12.15 x86_64，glibc 2.36，20 GiB 系统盘 |
| 内存 | 系统可见 466,544 KiB，无交换空间 |
| 构建 | Rust stable 1.101.0、cargo-portable 0.9.0、release、默认特性加 serde，glibc 2.31 基线 |
| 执行 | 普通用户，套件串行，保留测试内部并发，11:29:20–11:29:23 UTC |
| 采样 | 约 50 ms 间隔，共 40 次。最低 MemAvailable 337,748 KiB，oom_kill 开始与结束均为 0 |

本地交叉编译并检查 8 个程序的 ABI，压缩后经云助手传输 48 个分片。首次启动时默认工作目录
不可用，第二次脚本被当成编码文本。改为在 `/var/tmp` 以 Bash 执行明文脚本后，压缩包和各程序
均通过 SHA-256 校验。Linux tar 忽略了 macOS 扩展属性。最终命令返回码为 0，输出无截断。
测试结束后主动释放并回查实例、磁盘、安全组、交换机和 VPC，五类临时资源均剩余 0 个。

## 覆盖与限制

| 程序 | 常规通过 | 单独运行 |
| --- | ---: | --- |
| flakemint | 36 | |
| batch_buffer_test | 8 | |
| builder_boundaries | 15 | |
| clock_test | 42 | |
| encoding_test | 11 | |
| nivo | 25 | stress_nivo |
| proptest | 6 | |
| stress | 3 | stress、stress_polls |
| 总计 | 146 | 3 |

- Nivo 测试包含借用时钟、覆盖旧回调、自定义起点校验、回拨策略、零超时和过期竞争。
- 系统时钟混合负载为 2 线程，每线程 10,000 轮，单发后追加 31 个。Snowflake 与 Nivo
  各验证 640,000 个 ID，分别约 156.19 ms 和 156.22 ms。两者均受默认布局容量限制。
- 受控时钟下，Snowflake 覆盖 64 个 16 位序列的毫秒，Nivo 覆盖 1,024 个 12 位序列的毫秒，
  各验证 4,194,304 个 ID。四次压测累计验证 9,668,608 个 ID，每轮独立检查。
- MemAvailable 为系统可用内存，不能推算进程峰值 RSS。单机测试未覆盖抢占回收、跨机故障恢复
  和多核性能。Loom 和其他特性组合由开发机验证，性能对照见[本地基准](BENCHMARKS.md)。

## 复验

在项目根目录用已安装的 cargo-portable、jq 和 stable 工具链构建。保留 Cargo.lock，
按 Cargo 输出的实际可执行文件路径收集程序。

```bash
set -euo pipefail
target=x86_64-unknown-linux-gnu.2.31
out=$(mktemp -d)
mkdir "$out/bin"
cargo +stable portable doctor --target "$target" --project
CARGO_PROFILE_RELEASE_STRIP=symbols cargo +stable portable test \
  --target "$target" --locked --release --no-run --lib --tests \
  --features serde --message-format=json > "$out/build.jsonl"
jq -r 'select(.executable != null and .profile.test)
  | select(.target.name | test("^(flakemint|batch_buffer_test|builder_boundaries|clock_test|encoding_test|nivo|proptest|stress)$"))
  | [.target.name, .executable] | @tsv' "$out/build.jsonl" |
while IFS=$'\t' read -r name file; do cp "$file" "$out/bin/$name"; done
cd "$out/bin"
test "$(find . -type f | wc -l)" -eq 8
cargo +stable portable audit --target "$target" ./*
shasum -a 256 ./* > SHA256SUMS
pwd
```

通过授权的私有通道传输以上目录，独立验证清单来源。在目标机以普通用户执行。
使用临时云资源时设置自动释放时间，完成后主动释放并核对附属资源。

```bash
set -euo pipefail
sha256sum -c SHA256SUMS
export PROPTEST_CASES=256
for suite in flakemint batch_buffer_test builder_boundaries clock_test encoding_test nivo proptest stress; do
  timeout 120 "./$suite" --test-threads=1 | tee "$suite.log"
  grep -Eq '^test result: ok\. [1-9][0-9]* passed; 0 failed' "$suite.log"
done
for engine in 0 1; do
  FLAKEMINT_NIVO=$engine SNOWFLAKE_THREADS=2 SNOWFLAKE_ROUNDS=10000 SNOWFLAKE_BATCH=31 \
    timeout 60 ./stress --ignored --exact stress --nocapture
done
timeout 120 ./stress --ignored --exact stress_polls --nocapture
timeout 120 ./nivo --ignored --exact stress_nivo --nocapture
```
