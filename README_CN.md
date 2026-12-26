# FlakeMint

[![Build](https://github.com/houseme/flakemint/actions/workflows/build.yml/badge.svg)](https://github.com/houseme/flakemint/actions/workflows/build.yml)
[![crates.io](https://img.shields.io/crates/v/flakemint.svg)](https://crates.io/crates/flakemint)
[![docs.rs](https://docs.rs/flakemint/badge.svg)](https://docs.rs/flakemint/)
[![License](https://img.shields.io/crates/l/flakemint)](./LICENSE-APACHE)
[![Downloads](https://img.shields.io/crates/d/flakemint)](https://crates.io/crates/flakemint)

**FlakeMint — High-performance, lock-free distributed ID generation for Rust.**

[English](README.md) · [基准与复测](docs/BENCHMARKS.md) · [512 MiB Spot 实测](docs/SPOT.md) · [设计方案](docs/FLAKEMINT.md)

FlakeMint 在进程内生成非负 64 位分布式 ID。起始时间和位布局相同时，Snowflake 和 Nivo
使用相同的 ID 格式。选型首先考虑多个工作线程如何共享预留序列。

| 需求 | 建议用法 | 顺序保证 |
| --- | --- | --- |
| 长期运行的线程频繁单发 | 从一个 `Nivo` 根实例为每个线程克隆一次，复用各自的可变句柄 | 每个句柄递增，多个线程可乱序交付各自预留的区间 |
| 共享句柄、短生命周期任务、频繁跨毫秒 | 共享一个 `Snowflake` 根实例 | 所有克隆共享一条有序预留序列，一次精确批量可能跨多个预留段 |

**每个独立根实例必须独占节点。** 两个独立实例在重叠时间内复用同一节点，即使引擎或版本不同，
也可能产生重复 ID。克隆共享状态。两种引擎均不保证业务编号连续或跨线程返回有序。

## 安装 FlakeMint 0.1.0

在项目的 `Cargo.toml` 中添加依赖。

```toml
[dependencies]
flakemint = "0.1.0"
```

[crates.io](https://crates.io/crates/flakemint) · [API 文档](https://docs.rs/flakemint) · [更新日志](CHANGELOG.md)

## 生成第一个 ID

默认启用 `std`，使用系统时钟。节点 103 由数据中心 3 和机器 7 组合而成，即
`(3 << 5) | 7`。第二个参数设为零，表示不提前使用未来毫秒。

```rust,no_run
use flakemint::{Error, Nivo};

fn main() -> Result<(), Error> {
    let root = Nivo::new(103, 0)?;
    let mut worker = root.clone();
    match worker.try_next_id()? {
        Some(id) => println!("{id}"),
        None => println!("retry later"),
    }
    Ok(())
}
```

`Ok(None)` 表示当前操作需要等待，可在业务截止时间内安排重试。`Err` 需要根据错误类型单独处理。
轮询调用在争用下仍可能重试 CAS，自定义时钟本身也可能阻塞。

## 三种批量接口

| 方法 | 调用结果 | 容量不足或出错时 |
| --- | --- | --- |
| `next_ids(n)` | 成功时返回含 n 个 ID 的新向量 | 可等待。出错时丢弃已预留的前缀。 |
| `next_ids_into(n, &mut ids)` | 成功时追加 n 个 ID，容量足够时无需分配 | 可等待。出错时保留已写入向量的前缀。 |
| `try_reserve_ids(limit)` | 返回单个编码毫秒内一段连续 ID 的双端迭代器 | 不等待时钟，可能返回短批或空批。 |

处理多个独立批次时，用 `clear()` 复用分配。外部输入应先限制数量，再调用 `try_reserve`。
向已有数据追加时，保存调用前的长度，以便在出错后识别成功写入的部分。已预留的 ID 不会归还。

## 选择时钟

- `Nivo::new(node, lead)` 读取默认时钟。`Nivo::with_clock` 在默认布局下接受自定义时钟。
- `Nivo::builder().finalize_with_clock(clock)` 保留回调的具体类型，可以借用局部状态，
  无需为时钟单独分配 Box。它覆盖先前配置的 `clock_source`，并沿用 Builder 的起始时间、
  布局、逻辑领先、回拨策略和等待预算。
- 需要把不同类型的时钟放进同一生成器类型时，两个引擎都支持
  `clock_source(...).finalize()`。回调需要满足 `'static`，所有克隆共享该回调。

下面借用一个原子时钟，复用向量生成两批共 200 个 ID，再预留该毫秒的剩余容量。
即使只读末项，整段 ID 也已归调用方所有。推进时钟后，新毫秒的序列从零开始。

```rust
use flakemint::{Error, Nivo};
use std::sync::atomic::{AtomicI64, Ordering};

fn main() -> Result<(), Error> {
    let now = AtomicI64::new(1_640_995_201_000);
    let mut worker = Nivo::builder()
        .data_center_id(&|| Ok(3))
        .machine_id(&|| Ok(7))
        .finalize_with_clock(|| now.load(Ordering::Relaxed))?;

    let mut ids = Vec::with_capacity(100);
    for batch in 0..2 {
        ids.clear();
        worker.next_ids_into(100, &mut ids)?;
        assert_eq!(worker.decompose(ids[0]).sequence, batch * 100);
    }

    let mut rest = worker.try_reserve_ids(5_000)?;
    assert_eq!(rest.size_hint().0, 4_096 - 200);
    assert_eq!(rest.next_back(), Some(worker.compose(1_000, 3, 7, 4_095)?));
    assert_eq!(worker.try_next_id()?, None);

    now.fetch_add(1, Ordering::Relaxed);
    assert_eq!(worker.try_next_id()?, Some(worker.compose(1_001, 3, 7, 0)?));
    Ok(())
}
```

## 根据实测选型

Apple M5 Max，release 默认特性。每行独立配对比较，耗时越低越好。最后两行按两次调用合计计时。

| 操作 | Snowflake | Nivo | Nivo 时钟入口 |
| --- | ---: | ---: | --- |
| 默认布局，含重试的一次成功轮询 | 241.34 ns | 241.15 ns | 系统 |
| 22 位序列，单发 | 23.61 ns | 20.37 ns | 系统 |
| 22 位序列，复用向量追加 100 个 | 26.76 ns | 28.37 ns | 系统 |
| 固定时钟，单发 | 3.44 ns | 1.59 ns | 泛型 |
| 固定时钟，复用向量追加 100 个 | 14.46 ns | 10.94 ns | 泛型 |
| 固定时钟，预留 100 个并读取末项 | 3.28 ns | 3.18 ns | 泛型 |
| 计数器每轮推进 1 ms，两次单发 | 6.81 ns | 9.38 ns | 泛型 |
| 系统时钟每轮额外推进 1 ms，两次单发 | 47.36 ns | 50.91 ns | 泛型 |

泛型时钟使用 `finalize_with_clock`。单独复测 Nivo 的两种时钟入口时，固定时钟复用向量
写入 100 个 ID，泛型入口比装箱回调少用 13.3% 的时间。固定时钟使用 53 位序列，用来观察
发号开销，不能推算系统时钟的持续吞吐。默认布局下每个节点每毫秒仍有 4,096 个序列。
两种强制跨毫秒场景中 Snowflake 更快。差异不足 5% 视为持平，详见[对照和复验方法](docs/BENCHMARKS.md)。

在一台 [1 vCPU、512 MiB Debian Spot 真机](docs/SPOT.md)上，无交换空间运行通过
149 个不同测试项，四轮压测共核验 9,668,608 个 ID。该结果用于验证功能和小内存适配。

## 位布局和时间查询

| 字段 | 默认位宽 | 含义 |
| --- | ---: | --- |
| 符号 | 1 | 恒为零 |
| 时间 | 41 | 自 2022-01-01 00:00:00 UTC 起经过的毫秒数 |
| 数据中心 | 5 | 0–31 |
| 机器 | 5 | 0–31 |
| 序列 | 12 | 0–4,095 |

两个 Builder 均支持自定义起始时间、时钟、字段位宽、节点提供器与校验函数、回拨策略。
四个有效载荷字段合计 63 位，每个节点字段最多 16 位。零位宽字段只接受零值。
默认布局每个节点每毫秒有 4,096 个可预留序列。

`compose` 接受相对于起点的**经过毫秒数**。`id_range_at` 接受**绝对 Unix 毫秒**，
返回同一布局和起始时间下所有节点的数值闭区间。回拨和逻辑领先可能让编码时间偏离墙钟。

```rust
use flakemint::{ClockDriftStrategy, Error, Snowflake, SnowflakeId};

fn main() -> Result<(), Error> {
    let sf = Snowflake::builder()
        .data_center_id(&|| Ok(3))
        .machine_id(&|| Ok(7))
        .clock_source(|| 1_640_995_201_000)
        .clock_drift_strategy(ClockDriftStrategy::Error)
        .finalize()?;

    let id = sf.next_id()?;
    let parts = sf.decompose(id);
    assert_eq!(parts.time, 1_000);
    assert_eq!(sf.compose(1_000, 3, 7, 0)?, id);
    assert!(sf.id_range_at(1_640_995_201_000)?.contains(&id));
    assert_eq!(SnowflakeId::from_base36(&id.base36())?, id);
    Ok(())
}
```

## 运行与部署

- **Nivo 预留段**。同一墙钟毫秒内连续单发时，预留量从 1 逐次翻倍至 64。
  新克隆从空段开始。即使命中私有尾段也会读时钟。尾段过期时，只有共享游标仍与该段末尾吻合，
  才复用本次采样。若其他线程推进游标，则重新读时钟。显式批量不会额外预取，
  轮询批量可能只返回当前尾段。
- **等待**。两个 Builder 默认使用 `Wait`。启用 `std` 时，`wait_timeout` 从首次等待开始计时，
  整个批次共用同一预算。零超时禁止等待。没有超时时，时钟停滞可能导致 `next_id` 和精确批量接口无限等待。
  超时无法中断自定义回调。
- **时钟变化**。Nivo 的 `max_lead_ms` 允许提前使用有限的未来时间，Builder 默认值为零。
  超出领先量后，`Wait` 按完整时间差检查 `max_clock_drift_ms`，`Error` 拒绝回拨，
  `LastTimestamp` 可以用完上一毫秒的剩余序列。直接使用 `new` 和 `with_clock` 时，
  超限回拨返回 `ClockDriftExceeded`，起始时间之前返回 `BeforeEpoch`。逻辑领先只增加短时突发余量。
- **进程重启**。切换到新的独占节点，或先隔离旧实例，再等待时钟严格越过历史最大**预留**时间，
  包括逻辑领先的部分。数据库中最后一条记录可能遗漏未交付的预留号。库本身不持久化游标，也不分配跨机租约。

## 从 snowflake_me 2.4.0 迁移

将依赖名和 Rust 导入路径改为 `flakemint`。先保留 `Snowflake` 引擎、起始时间、
字段位宽和节点配置。切换写入前，用 `decompose` 和 `compose` 验证已有 ID 可以往返。
新旧系统并行发号时使用不同节点。切换到 `Nivo` 后，即使 ID 格式一致，
不同工作线程之间的预留与交付顺序也可能改变。

## 特性和验证

| 特性 | 作用 |
| --- | --- |
| `std`（默认） | 系统时钟和等待超时 |
| `serde` | 数值序列化，以及避免客户端整数精度损失的字符串包装类型 `SnowflakeIdString` |
| `ip-fallback` | 自动发现节点，地址截断后可能冲突 |
| `metrics`、`tracing` | 按引擎记录计数、序列利用率和事件 |
| `use-strong-cas` | 启用强 CAS，默认使用可重试的弱 CAS |
| `full` | 启用全部集成，保留弱 CAS，除非显式覆盖 |

使用 `no_std` 时关闭默认特性，提供分配器、原生 64 位原子和时间源。
可用 `with_clock`、`finalize_with_clock`、`clock_source` 或 `set_time_source` 提供时间。
可独立启用 `serde`。

`nivo_ids_generated_total` 统计交付给调用方的 ID，不包含内部预取。
`nivo_sequence_utilization`、`nivo_sequence_exhaustion_total` 和
`nivo_clock_drift_events_total` 分别表示序列利用率、序列耗尽和回拨事件。
经典引擎使用 `snowflake_` 前缀。

```sh
cargo run --locked --example nivo
cargo test --locked --all-features
cargo test --locked --no-default-features
cargo bench --locked --bench bench -- 'nivo/(high_capacity|rollover|delivery|fixed_single|fixed_batch)/'
FLAKEMINT_NIVO=1 cargo test --locked --release --test stress -- --ignored --exact stress --nocapture
```

[运行示例](examples/nivo.rs) · [原始 snowflake_me 2.4.0](https://github.com/houseme/snowflake-rs/tree/2.4.0) · [MIT](LICENSE-MIT) 或 [Apache-2.0](LICENSE-APACHE)
