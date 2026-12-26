# FlakeMint 实施与验证方案

0.1.0 · [更新日志](../CHANGELOG.md) · [接入示例](../README_CN.md) · [性能对照](BENCHMARKS.md) · [真机验证](SPOT.md)

## 1. 版本范围

FlakeMint 0.1.0 基于 [snowflake_me 2.4.0](https://github.com/houseme/snowflake-rs/commit/a010692411adf494970e211ae418b707fc66c428)
独立演进。包名与 Rust 导入路径均为 `flakemint`，沿用 MIT 或 Apache-2.0 双许可。
主包限定发布到 crates.io，fuzz 工程保留禁发配置。普通分支和 PR 只执行校验，发布使用独立的 `release.yml`。

| 需求 | 选择 | 交付依据 |
| --- | --- | --- |
| 已有系统兼容 | 保留 Snowflake、Builder、SnowflakeId、编解码、可调布局、时钟策略和已有 Cargo 特性 | 老测试套件和位级向量 |
| 多线程高频发号 | 独立的 Nivo 工作句柄，共享一个原子游标，本地持有不相交的序列段 | Loom、并发集合校验、争用基准 |
| 容忍短时过载与小幅回拨 | 显式逻辑时间上限，0 表示不允许领先 | 冻结、跨毫秒、回拨、上限、恢复测试 |
| 保持精简 | 复用 ID、时钟、原子类型和错误；无后台任务、数据库、运行时、全局线程注册或新运行依赖 | Cargo 清单、代码审查、no_std 验证 |

## 2. 安装和迁移

1. 在使用方的 Cargo.toml 中添加 `flakemint = "0.1.0"`。本地联调可使用相邻目录路径依赖。
2. 从 `snowflake_me` 迁移时先保留 Snowflake 和原节点、起点及布局。对历史 ID 做解码与重组验证。
3. 需要共享预留顺序时使用 Snowflake。长驻线程可试用 Nivo，每个线程复用独立克隆。
   两者都支持自定义位宽、阻塞等待和回拨策略。切换引擎时按第 5 节隔离节点。
4. 本地复验命令见第 6 节。发布检查见第 7 节。

## 3. 数据契约与接口

| 字段 | 位号 | 解释 |
| --- | --- | --- |
| 符号 | 63 | 恒为零 |
| 时间 | 62..22 | 从 1640995200000（2022-01-01 UTC）起的 41 位毫秒偏移 |
| 节点 | 21..12 | 0 到 1023，对应经典默认布局的 (data_center_id << 5) OR machine_id |
| 序列 | 11..0 | 0 到 4095，按节点和编码毫秒独立 |

默认 Snowflake 的 compose、decompose 和 id_range_at 可直接处理 Nivo ID。
自定义布局须自行隔离。编号 0 是合法 ID。时间字段溢出永不回绕。
同一 ID 空间内节点由部署方独占，**严禁让两个独立生成器在同一节点和重叠时间区间发号**。
编码中没有算法标志，Snowflake 和 Nivo 同样受此限制。

| 接口 | 语义 |
| --- | --- |
| `Nivo::new(node_id, max_lead_ms)` | 系统时钟或 no_std 全局时钟，两个参数均为 u16。节点超界拒绝构造 |
| `Nivo::with_clock(node_id, max_lead_ms, clock)` | 注入线程安全、返回 Unix 毫秒 i64 的回调，配置在所有句柄间共享 |
| `Nivo::builder().finalize_with_clock(clock)` | 保留具体时钟类型并允许借用，覆盖已有时钟回调。节点布局、等待与回拨规则沿用 Builder |
| `clone()` | 新工作句柄只共享时钟、节点、上限和原子游标，不复制未发完的区间 |
| `try_next_id(&mut self)` | 返回 Result<Option<SnowflakeId>, Error>。无容量时返回 None，由调用方安排重试 |
| `try_reserve_ids(&mut self, limit)` | 返回拥有区间的迭代器，至多 limit 个且不跨编码毫秒，可短批或空批。0 不读时钟、不改状态 |

每个长期工作线程或异步任务持有一个可变句柄。不要每次请求都新建或 clone。
轮询接口不等待时钟，调用方可在 None/空批时使用自己的限时退避。回调本身可能阻塞。
创建共享状态允许一次堆分配。常规单发和预留只做整数运算、时钟读取和必要的原子操作。
无 std 时需要 alloc 和 64 位原子，时钟由调用方提供。首版不引入通用算法 trait 或多层适配器。

## 4. Nivo 状态机

共享原子保存**最后预留的完整 ID**，包括节点位。初始哨兵为 `u64::MAX`，
合法 ID 的符号位恒为零。每份句柄保存自己的未消费区间、上次单发预留的时钟样本与段大小。

1. 本地有未消费序列时仍读时钟。墙钟未超过编码时间且回拨策略允许时，优先交付私有尾段。
   若墙钟已经超过编码时间，直接以私有段最后一个 ID 为预期值，用 CAS 尝试预留新毫秒。
   失败后重新加载游标、重新采样，即使竞争者也进入了刚才采样的毫秒。
2. 没有私有段时以 Relaxed 加载共享游标。所有配置只读，游标不发布其他可变数据。
   已到达 `last_id` 时返回 `OverTimeLimit`。其他句柄仍可使用它们已持有的有效区间。
3. 毫秒可复用且序列未满时从 `cursor + 1` 开始。进入新毫秒时从该节点的序列零开始。
   首次使用单独识别哨兵。回拨超过领先量时按配置执行等待、报错或复用上一时间戳。
   整个毫秒已满时，只有下一毫秒处于允许的领先范围内才能提前使用。满序列本身不算回拨。
4. 非空请求的末项为 `first.saturating_add(request - 1).min(first | sequence_mask)`。
   饱和加法避免溢出，再按本毫秒的最大序列截断。CAS 成功后独占闭区间，返回迭代器使用半开区间。
   普通争用只在同一编码毫秒尚有剩余序列时复用采样，跨毫秒或满序列重新采样。
5. 单发按需动态分片。首次只取 1 个，同一毫秒内连续耗尽则按 1、2、4、8、16、32、64 递增。
   跨物理毫秒回到小段，避免冷工作线程长期占用容量。显式批量按请求截断，不隐式多拿。
   与固定切分节点位相比，空闲线程没有永久配额。代价是丢弃句柄时最多可能浪费 63 个自动预留 ID。
6. 位拼接为 `(logical_ms << 22) | (node_id << 12) | sequence`。
   返回的迭代器无需借用句柄。被丢弃的预留、被取消的请求都不会回收。连续预留并不保证业务 ID 无间隙。

### 不变量与反例

- 同一共享实例的成功 CAS 在单个原子上有全序，从首次预留起游标严格增加，下一段起点不小于上一段终点。
  句柄只消费各自区间，clone 不复制区间，因此不会重发。
- 一个工作句柄按预留顺序递增。不同句柄可能先返回较大的号，再返回另一段较小的号。
  不以跨线程完成顺序或数据库提交顺序推断因果关系。提前消费未来时间会影响按时间查询的边界。
- 领先上限 L 在冷启动冻结时最多允许 4096 × (L+1) 个预留。上限为 0 时一毫秒只能预留 4096 个。
  领先只提供短时突发余量，不能提高固定格式每秒约 409.6 万个 ID 的持续容量。
- 回拨约束逐次按句柄采样。禁止无限推进逻辑时间。进程重启会失去游标，时钟回拨、
  双主或重叠部署可能导致重复，库不提供跨进程租约、持久化或单调时钟服务。

## 5. 实战接入、迁移和回退

1. 选一组从未与现网重叠的节点。例，数据中心 3、机器 7 对应节点 103。
   先用 L=0 和独立测试表。比较 Nivo 与经典解码结果、符号位、编码/解码、查询上下界。
2. 每个进程只初始化一次，按工作线程 clone。短批按实际数量提交。
   空批让出执行权并在业务截止时间内重试。超界回拨时暂停该节点并检查授时；不要重建生成器清空状态。
3. 观测每秒成功数、空批率、每批实际大小、回拨错误、编码时间减墙钟的分位值、p99/p99.9、
   CPU 和数据库唯一键冲突。初始不启用时间领先。确认下游能处理未来时间后才小范围试 L=1。
4. 灰度可按隔离节点从 1% 到 10% 再到全量。重复、符号位异常、时间超界立即停发。
   同负载尾延迟或 CPU 持续恶化时暂停扩容。回退先停旧工作句柄、等待在途请求清空，再切换新节点。
5. 复用节点前须有独占权，墙钟必须严格大于历史预留的最大编码毫秒。
   业务若依赖重启安全，需外部持久化安全上界并在发号前完成写入或使用新的独占节点；
   单靠最后一条已提交业务记录无法覆盖预留和崩溃窗口。无法证明上界时不要复用该节点。

## 6. 验收矩阵与可执行命令

从新库根目录执行。工具链使用 stable，Loom 按两种 CAS 串行执行。

```sh
cargo +stable fmt --all --check
cargo +stable clippy --locked --all-targets --all-features -- -D warnings
cargo +stable clippy --locked --all-targets --no-default-features -- -D warnings
cargo +stable test --locked
cargo +stable test --locked --all-features
cargo +stable test --locked --no-default-features
cargo +stable test --locked --no-default-features --features serde
cargo +stable test --locked --release
RUSTFLAGS="--cfg loom" cargo +stable test --locked --test loom_test
RUSTFLAGS="--cfg loom" cargo +stable test --locked --test loom_test --features use-strong-cas
RUSTDOCFLAGS="-D warnings" cargo +stable doc --locked --no-deps --all-features
RUSTDOCFLAGS="-D warnings" cargo +stable doc --locked --no-deps --no-default-features
cargo +stable run --locked --example nivo
cargo +stable test --locked --release --test nivo -- --ignored --nocapture
cargo +stable test --locked --release --test stress -- --ignored --exact stress_polls
cargo +stable bench --locked --bench bench -- --test
cargo +stable bench --locked --bench bench -- 'nivo/'
```

| 项目 | 检查与失败条件 |
| --- | --- |
| 兼容性 | 运行迁入的全部原测试，按默认布局比较跨节点拼接、解析和编码。API、ID、默认 epoch 变化即失败 |
| 动态分段 | 大小 0、1、边界、usize::MAX，跨 tick、提前丢弃、clone、旧段过期、短批与空批。出现倒序或重复即失败 |
| 时间 | 冻结时严格与容许领先的精确容量，刚好到阈值及超界回拨、恢复、epoch 前、最后毫秒和最终 i64::MAX |
| 并发 | Loom 枚举竞争、临界点、克隆及剩余段。多线程压测汇总后排序逐个校验，不允许重复、字段串位、单句柄倒序或永久自旋 |
| 性能 | 固定时钟分别测单线程和并发，使用相同 ID 数、时钟回调和构造位置。预热并排除线程创建、验证和排序。真实时钟单列，不混淆容量和 CPU 开销 |

对照实验按 A1/B1/B2/A2 重复，A 为经典，B 为 Nivo。先看两次 A 是否漂移超过 5%，
超过时重测或只报告观察值。固定时钟对照每轮不超过 4096 个 ID，保留未用尾段的余量。
并发测试中超时、错误、零样本或吞吐靠少发 ID 获得的结果均无效。
不把模型测试当作跨机证明，不把局部加速当作生产 SLA。

## 7. 发布流程

仓库使用与 Cargo.toml 完全一致的稳定版标签，例如 `0.1.0`，不带 `v` 前缀。
更新 Cargo.toml、Cargo.lock、双语 README 和更新日志，在 CHANGELOG.md 中保留精确的
`## 0.1.0` 格式。发布前在干净的 main 提交上运行第 6 节检查，核对待发布文件。

```sh
git status --short
cargo +stable package --locked --list
cargo +stable publish --registry crates-io --locked --dry-run
```

### 首发和授权

首次从已推送并通过 CI 的提交运行 `cargo +stable publish --registry crates-io --locked`。
确认 crates.io 中的版本和归档提交匹配后，再推送该提交的版本标签。
后续自动发布使用 [crates.io Trusted Publishing](https://crates.io/docs/trusted-publishing)，仓库为
`houseme/flakemint`，工作流文件名为 `release.yml`，环境为 `release`。
工作流仅在缺少目标版本时申请短期令牌。无需将个人 Cargo 令牌复制到 GitHub。

### 标签发布

```sh
version=$(cargo metadata --locked --no-deps --format-version 1 | jq -r '.packages[0].version')
git tag -a "$version" -m "FlakeMint $version"
git push origin "refs/tags/$version"
```

[发布工作流](https://github.com/houseme/flakemint/actions/workflows/release.yml)检查标签、main 提交历史和更新日志，
复用构建矩阵。目标版本不存在时执行预演和发布，已存在时跳过上传。
创建 GitHub Release 前核对 crates.io 归档的 Git 提交，发布说明取自对应版本的更新日志。
失败后可对同一标签重跑。归档提交不一致时停止并排查，不移动已发布的标签。
最后检查 crates.io、docs.rs 和 GitHub Release，在独立工程用精确版本运行 README 示例。
