# chilux

[English](README.md) | 简体中文

[![CI](https://github.com/skyline93/chilux/actions/workflows/ci.yml/badge.svg)](https://github.com/skyline93/chilux/actions/workflows/ci.yml)

chilux 是用 Rust 编写的 Redis 兼容内存键值缓存,专注于低尾延迟、多核吞吐与紧凑的单键内存占用。

## 项目状态

v0.1.0 是首个版本。当前代码覆盖字符串数据类型、过期、淘汰、可观测性、打包、快照、
追加日志与主从复制(后三者不在 0.1.0 标签中)。事务、Pub/Sub、Lua 脚本、集群模式与
非字符串数据类型尚未实现。

## 环境要求

- Linux(io_uring,可回退 epoll)或 macOS(kqueue)。
- Rust 1.85 或更新版本。`rust-toolchain.toml` 固定了 CI 使用的确切工具链。

## 特性

- **Redis 协议**:支持 RESP2 与 RESP3 线格式,兼容现有 Redis 客户端。
- **字符串与过期**:`GET`/`SET` 支持 `EX`/`PX`/`NX`/`XX`/`GET`/`KEEPTTL`,计数器、
  `MGET`/`MSET`、键管理、`SCAN`、TTL 与过期、`maxmemory` 淘汰策略。
- **共享内存、多线程设计**:数据只保存一份,存放在分段分片的表中;每个连接固定到
  带独立事件循环的工作线程。
- **可插拔事件循环后端**:Linux 上使用 `io_uring` 与 `epoll`,macOS 上使用 `kqueue`。
- **分配器可选**:构建时选择 mimalloc(默认)或 jemalloc。
- **可观测性**:Redis 风格的 `INFO` 各分区、`SLOWLOG`,以及 Prometheus `/metrics` 端点。
- **持久化**:逐分片快照(`SAVE`、`BGSAVE`)与支持 `appendfsync always|everysec|no`
  的追加日志,崩溃后可恢复。
- **复制**:全量与部分重同步、`REPLICAOF`,支持手工提升为主。
- **静态二进制**:可用 musl 构建自包含的 Linux 二进制,适合容器与最小化主机。

## 快速开始

### 从源码构建

```bash
cargo build --release
./target/release/chilux --port 6379
```

确认服务已在运行:

```bash
redis-cli -p 6379 PING
```

### 使用 Docker 运行

```bash
docker build -t chilux .
docker run --rm -p 6379:6379 chilux
```

### 基准测试

```bash
CHILUX_PORT=6379 bench/run.sh --target chilux --duration 5
```

完整方法与可复现要求见 [docs/benchmarking.md](docs/benchmarking.md)。

## 配置

chilux 通过命令行参数配置,`--flag value` 与 `--flag=value` 两种写法均可用。

| 参数 | 默认值 | 说明 |
|---|---|---|
| `--bind ADDR` | `127.0.0.1` | 监听地址 |
| `--port PORT` | `6379` | 监听端口 |
| `--threads N` | 可用并行度 | 工作线程数;`1` 表示单线程无锁循环 |
| `--backend mio\|io_uring` | Linux 上为 `io_uring`,其他平台为 `mio` | 事件循环后端 |
| `--maxmemory SIZE` | `0`(不限制) | 内存上限,例如 `256mb`、`2gb` |
| `--maxmemory-policy POLICY` | `noeviction` | 淘汰策略 |
| `--slowlog-log-slower-than US` | `10000` | 慢日志阈值(微秒);负值表示关闭 |
| `--slowlog-max-len N` | `128` | 慢日志最大条数 |
| `--metrics-bind ADDR` | `127.0.0.1` | Prometheus 端点监听地址 |
| `--metrics-port PORT` | `0`(关闭) | Prometheus 端点端口 |
| `--dir PATH` | `.` | 快照与日志所在目录 |
| `--appendonly yes\|no` | `no` | 开启追加日志 |
| `--appendfsync POLICY` | `everysec` | `always`、`everysec` 或 `no` |
| `--replicaof HOST PORT` | 无 | 启动时跟随主节点 |

运行 `chilux --help` 查看完整列表;详见 [docs/configuration.md](docs/configuration.md)。

## 命令

chilux 实现了 Redis 命令集中的一个聚焦子集,覆盖连接建立、字符串、计数器、键管理、
TTL、扫描、服务端自省、持久化与复制。事务、Lua 脚本、Pub/Sub、集群模式与非字符串
数据类型不在当前范围内。

支持的命令见 [docs/commands.md](docs/commands.md)。

## 可观测性

- `INFO [section]` 报告 server、client、memory、stats、keyspace、命令统计与延迟统计。
- `SLOWLOG GET|LEN|RESET` 暴露超过慢日志阈值的命令。
- `--metrics-port` 在 `/metrics` 提供 Prometheus 指标,包含 `redis_exporter` 使用的字段名。

详见 [docs/observability.md](docs/observability.md)。

## 文档

- [配置](docs/configuration.md)
- [命令参考](docs/commands.md)
- [可观测性](docs/observability.md)
- [部署](docs/deployment.md)
- [基准测试](docs/benchmarking.md)
- [变更日志](CHANGELOG.md)

## 开发

```bash
cargo xtask ci        # 格式检查、clippy(-D warnings)与工作区测试
```

CI 在 Linux 与 macOS 上运行同一入口,并包含四种语言的客户端冒烟测试、短时 fuzz 与
容器构建。见 [.github/workflows/ci.yml](.github/workflows/ci.yml)。

工作区结构如下:

| 代码库 | 职责 |
|---|---|
| `chilux-proto` | RESP2/RESP3 增量解析器与回复编码器 |
| `chilux-store` | 分段分片存储、条目布局、开放寻址表、淘汰 |
| `chilux-time` | 粗粒度时钟与用于过期的分层时间轮 |
| `chilux-net` | 连接缓冲与事件循环后端 |
| `chilux-server` | `chilux` 服务端二进制 |
| `chilux-bench` | 进程内微基准驱动 |
| `chilux-compat` | 差分测试工具 `chilux-diff` 与 `chilux-mget` 基准 |
| `xtask` | 格式、检查、测试与基准回归自动化 |

## 许可证

基于 [Apache License, Version 2.0](LICENSE) 授权。
