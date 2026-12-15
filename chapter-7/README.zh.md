# 第七章　如何分析查询性能

[English](README.md)

为什么同一份日报在 Iceberg 上读的行数更少，耗时却可能更长？本章只用一个 Bash 或 Zsh 终端和支持 `up --wait` 的 Docker Compose。在含本文件的 chapter-7 目录开始。首次运行可能需要联网拉取 ClickHouse 26.8.6.5 和 MinIO 的固定镜像。无需安装本机 ClickHouse、搭建目录服务或下载第六章数据。实验不向主机开放端口。

## 1. 小实验，代码 7.1～7.13

从 [tools.md](tools.md) 按顺序复制到同一个终端。已经进入 chapter-7 时略过第一行 `cd chapter-7`。先核对版本。完成后保留集群，继续做 7.14。只做日报实验可以直接看第 2 节。

也可以用 Python 3.8 及以上版本的标准库自动执行小查询和检查。

```sh
docker compose up -d --wait
python3 examples.py results/tools
```

在 results/tools 下查看 processes.txt、cluster.txt、samples.txt 和 stacks.txt。最后一个文件是 3 亿行查询的 CPU 折叠栈。若要绘图，执行 `cp results/tools/stacks.txt cpu-folded.txt` 后，从 7.13 的 `fg_repo=` 那行继续。绘图需要 curl、Perl 和访问 raw.githubusercontent.com 的网络条件。若无法采样或下载，直接读图 7.1，继续做 7.14。

## 2. 日报实验，代码 7.14～7.25

在本机终端执行一次 7.14。初始化会启动或复用协调节点、启动 MinIO，重建 chapter7 数据库中的实验表。看到成功提示后再进入客户端。

```sh
sh setup.sh
docker compose exec coordinator clickhouse-client -m -d chapter7
```

实验沿用第六章的六个日期和日报定义，本地生成固定的合成数据。两张 Iceberg 表只有 7 月 15 日的文件布局不同。每次初始化都使用新的对象路径。对象存储账号仅供本地实验使用。

| 表 | 总行数 | 文件总数 | 7 月 15 日文件数 | 当天每个文件的行数 |
| --- | ---: | ---: | ---: | ---: |
| lake_small | 300,000 | 35 | 25 | 2,000 |
| lake_compact | 300,000 | 12 | 2 | 25,000 |

从这里开始一直使用同一个 `coordinator :)` 会话。按编号逐段复制，不要整份执行 SQL 文件。

| 从哪里复制 | 执行顺序 | 核对结果 |
| --- | --- | --- |
| [steps.sql](sql/steps.sql) | 7.15、7.16 各一次 | 第一行是站点 0，45 次访问、45 名访客。校验为 1 |
| steps.sql | 7.17 两条各五次 | 第 2、4 轮互换顺序。FORMAT Null 显示 0 行正常 |
| [profile.sql](sql/profile.sql) | 7.18（A） | 两组各五次，比较读量和中位耗时 |
| profile.sql | 7.19～7.21 | 找主键索引、读端输出、聚合输入和读端算子 |
| profile.sql | 7.22（B）、7.23（C）、7.24（D） | 按 ID 对照 B 和 C。D 核对文件数和每个文件的行数 |
| steps.sql | 7.25a 一次，7.25b 五次 | 先确认校验为 1，再计时 |
| profile.sql | 重跑 A、B、C | 三组各五次。B、C 各有 15 条请求 |

[report.sql](sql/report.sql) 是共用模板，[setup.sql](sql/setup.sql) 定义本地表和查询 system.query_log 的视图 timed_runs，[check.sql](sql/check.sql) 校验数据。这三份都由初始化脚本自动执行。

### 结果与书中不同时

- 断开会话后用 7.14 第二行重连，从 7.15 重建临时表并重新计时。旧记录会被新的开始时间排除，无需重新造数。请勿同时运行两组计时。
- 校验为 0 时先检查当前数据库和样例表是否刚被重建。次数不足只补缺少的查询，超出则新开会话。B 或 C 缺行时先重查 A 刷新日志。显示的 ID 只取前八位，C 按完整 ID 关联。
- 读端应输出 50,000 行。本例 MergeTree 通常扫描七个粒度，共 57,344 行。两份 Iceberg 均裁剪 10 个文件，分别打开 25 个和 2 个。若不一致，先查 D。GET 次数和毫秒数可以波动，跑得更快不是通过条件。
- 两张 Iceberg 表写入同一批排好序的访问记录。批次不同也会改变文件元数据和编码后的字节数。实验无法推算单次 GET 的固定代价，也不能还原第六章原始计时的全部差距。

### 独立复核和清理

在空提示符按 Ctrl+D 退出。可选运行 `python3 verify.py`，在新会话中检查报表、文件布局、读量和请求 ID，不要求耗时满足固定顺序。执行 `docker compose --profile lake down` 移除实验容器。如需同时移除本实验的匿名数据卷，改用 `docker compose --profile lake down -v`。
