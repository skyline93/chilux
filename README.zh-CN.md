# chilux

[English](README.md) | 简体中文

[![CI](https://github.com/skyline93/chilux/actions/workflows/ci.yml/badge.svg)](https://github.com/skyline93/chilux/actions/workflows/ci.yml)

chilux 是用 Rust 编写的 Redis 兼容内存键值缓存,专注于低尾延迟、多核吞吐与紧凑的单键内存占用。

## 项目状态

当前代码覆盖字符串数据类型、过期、淘汰、可观测性、打包、逐分片快照、支持后台重写的
追加日志、支持认证与只读副本的主从复制、`WAIT` 可确认写入与写入门控,以及配置文件与
Unix domain socket。事务、Pub/Sub、Lua 脚本、集群模式、非字符串数据类型与自动故障转移
尚未实现。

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
- **持久化**:逐分片快照(`SAVE`、`BGSAVE`,格式版本 2)与支持
  `appendfsync always|everysec|no` 的追加日志,崩溃后可恢复,支持 `BGREWRITEAOF`
  与自动重写阈值。
- **复制**:全量与部分重同步、`REPLICAOF`、只读副本、主节点认证(`masterauth`)、
  `REPLCONF ACK` 滞后上报、`WAIT` 可确认写入、`min-replicas-to-write` 写入门控,
  以及手工提升为主。
- **配置文件与 Unix socket**:`--config` / `CONFIG REWRITE` 使用 Redis 布局,
  `--unixsocket` 用于仅本机部署。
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
docker run --rm -p 6379:6379 -v chilux-data:/data chilux --dir /data --appendonly yes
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
| `--port PORT` | `6379` | 监听端口;`0` 表示关闭 TCP 监听 |
| `--unixsocket PATH` | 无 | 同时监听 Unix domain socket |
| `--unixsocketperm MODE` | `700` | Unix socket 权限(八进制);`0` 使用 umask |
| `--threads N` | 可用并行度 | 工作线程数;`1` 表示单线程无锁循环 |
| `--backend mio\|io_uring` | Linux 上为 `io_uring`,其他平台为 `mio` | 事件循环后端 |
| `--maxmemory SIZE` | `0`(不限制) | 内存上限,例如 `256mb`、`2gb` |
| `--maxmemory-policy POLICY` | `noeviction` | 淘汰策略 |
| `--maxclients N` | `10000` | 最大并发客户端数 |
| `--timeout SECONDS` | `0`(关闭) | 断开空闲超过该秒数的客户端 |
| `--client-output-buffer-limit SIZE` | `64mb` | 单客户端待发送输出上限;`0` 表示不限制 |
| `--proto-max-bulk-len SIZE` | `512mb` | 可接受的最大 bulk 字符串(1mb–512mb) |
| `--requirepass PASSWORD` | 无 | 要求 `AUTH default PASSWORD`(优先使用 `--requirepass-file` 或 `CHILUX_REQUIREPASS`) |
| `--requirepass-file PATH` | 无 | 从文件读取密码 |
| `--masterauth PASSWORD` | 无 | 认证主节点时使用的密码(优先使用 `--masterauth-file` 或 `CHILUX_MASTERAUTH`) |
| `--masterauth-file PATH` | 无 | 从文件读取主节点密码 |
| `--enable-debug-command` | 关闭 | 允许 `DEBUG SLEEP` 等阻塞式诊断子命令 |
| `--slowlog-log-slower-than US` | `10000` | 慢日志阈值(微秒);负值表示关闭 |
| `--slowlog-max-len N` | `128` | 慢日志最大条数 |
| `--metrics-bind ADDR` | `127.0.0.1` | Prometheus 端点监听地址 |
| `--metrics-port PORT` | `0`(关闭) | Prometheus 端点端口 |
| `--dir PATH` | `.` | 快照与日志所在目录 |
| `--dbfilename NAME` | `dump.chlx` | `--dir` 下的快照文件名 |
| `--appendonly yes\|no` | `no` | 开启追加日志 |
| `--appendfilename NAME` | `appendonly.aof` | `--dir` 下的日志文件名 |
| `--appendfsync POLICY` | `everysec` | `always`、`everysec` 或 `no` |
| `--replicaof HOST PORT` | 无 | 启动时跟随主节点 |
| `--replica-read-only yes\|no` | `yes` | 跟随主节点时拒绝写入 |
| `--repl-backlog-size SIZE` | `16mb` | 复制回 backlog 中保留的字节数 |
| `--repl-timeout SECONDS` | `60` | 主节点无流量多少秒后重建复制链接 |
| `--max-replicas N` | `64` | 可接入的副本数量上限 |
| `--repl-max-fullsync N` | `4` | 并发全量同步数量上限 |
| `--repl-pending-limit SIZE` | 与 backlog 相同 | 仍在同步的副本可缓冲的字节数 |
| `--min-replicas-to-write N` | `0`(关闭) | 主节点接受写入所需的好副本数量 |
| `--min-replicas-max-lag SECONDS` | `10` | 仍算作好副本的最近一次确认的最大年龄 |
| `--config PATH` | 无 | 从配置文件读取设置;命令行参数优先 |
| `--healthcheck` | 关闭 | 探测本地监听端口后退出,用于容器健康检查 |

运行 `chilux --help` 查看完整列表;详见 [docs/configuration.md](docs/configuration.md)。

## 命令

chilux 实现了 Redis 命令集中的一个聚焦子集,覆盖连接建立、字符串、计数器、键管理、
TTL、扫描、服务端自省、持久化与复制。事务、Lua 脚本、Pub/Sub、集群模式与非字符串
数据类型不在当前范围内。

支持的命令见 [docs/commands.md](docs/commands.md)。

## Python SDK

`sdk/python` 提供第一方 Python 客户端,除标准库外没有任何依赖。`AsyncClient` 执行命令,
`Client` 是同一命令层之上的同步门面,内置有界连接池、分块流水线与类型化错误映射。需要
Python 3.11 或更新版本,从源码安装:`pip install ./sdk/python`。

详见 [docs/python-sdk.md](docs/python-sdk.md)。

## 可观测性

- `INFO [section]` 报告 server、client、memory、stats、keyspace、命令统计与延迟统计。
- `SLOWLOG GET|LEN|RESET` 暴露超过慢日志阈值的命令。
- `--metrics-port` 在 `/metrics` 提供 Prometheus 指标,包含 `redis_exporter` 使用的字段名。

详见 [docs/observability.md](docs/observability.md)。

## 文档

- [配置](docs/configuration.md)
- [命令参考](docs/commands.md)
- [Python SDK](docs/python-sdk.md)
- [可观测性](docs/observability.md)
- [部署](docs/deployment.md)
- [基准测试](docs/benchmarking.md)
- [兼容性](docs/compatibility.md)
- [基准环境](docs/bench-env.md)
- [基准报告](docs/bench-reports/v0.2.md)
- [安全策略](SECURITY.md)
- [贡献指南](CONTRIBUTING.md)
- [变更日志](CHANGELOG.md)

## 开发

```bash
cargo xtask ci        # 格式检查、clippy(-D warnings)与工作区测试
cargo xtask sdk       # 构建服务端,然后运行 ruff、mypy 与 Python SDK 测试
```

CI 在 Linux 与 macOS 上运行同一入口,并包含 Python SDK 检查、四种语言的客户端冒烟测试、
短时 fuzz 与容器构建。见 [.github/workflows/ci.yml](.github/workflows/ci.yml)。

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
