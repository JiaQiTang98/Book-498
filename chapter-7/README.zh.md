# 第七章　跟着一份日报分析查询性能

[English](README.md)

沿着第 6 章的站点日报，先查日志，再看执行计划，最后用六轮实验比较文件布局。目录中已包含第 6 章的记录，下面的编号与第 7 章正文一致。

## 7.1 启动实验

在仓库或实验包的 `chapter-7` 目录打开 Bash 或 Zsh。需要 Docker 和支持 `up --wait` 的 Docker Compose，首次拉取镜像需要网络。实验使用固定镜像的 ClickHouse 26.8.6.5 和 MinIO，不向主机发布端口。默认项目名为 `book498-chapter7-case`。在单独的实验环境里运行，避免同时运行多个副本。

```sh
sh setup.sh
```

脚本会重建本实验的表和视图，生成 30 万条模拟访问记录并导入第 6 章的日志。看到 `Chapter 7 ready` 后再进入客户端。

```sh
docker compose exec coordinator clickhouse-client -d chapter7
```

## 7.2～7.17 跟着日报排查

打开 [sql/case.sql](sql/case.sql)，按编号逐段粘贴到同一个客户端里。临时表只在本次连接中有效。

| 代码 | 在输出中找什么 |
| --- | --- |
| 7.2 | 第 6 章各有 5 次查询。中位数为 2 ms 和 19 ms。 |
| 7.3～7.5 | 在本机观察一次休眠。再看历史日报中聚合处理器的执行时间，两边只差 0.015 ms。 |
| 7.6～7.8 | 对照分析耗时、第一轮的事件顺序和独立的缓存对照。缓存实验不含第 0 轮预热。 |
| 7.9 | 新实验的站点数为 1,000。比较所有站点，`small_ok`、`compact_ok` 都应为 1。 |
| 7.10～7.13 | 从 7 个 granule 算出扫描行数。对照两份执行计划里的聚合输入。 |
| 7.14 | 同一天总共 50,000 行，小文件组有 25 个文件，大文件组有 2 个。 |
| 7.15 | 整段 18 条语句只运行一次，书中只摘录第一轮。`FORMAT Null` 不打印日报结果。 |
| 7.16～7.17 | 每组 6 条，合计 18 条执行记录。先核对读取行数和文件数，再看耗时。 |

在 7.13 之后可以额外运行 [sql/row_counts.sql](sql/row_counts.sql)。查看最后三行，比较普通日报和两种长度的计划文本。脚本另用标签，不影响计时。`sql/report.sql` 是建视图的模板，`setup.sh` 会替换表名。

如果中断连接，用 7.1 的第二个命令重新打开客户端。查休眠记录从 7.3 开始，重做文件布局对比从 7.9 开始。7.16、7.17 可重复查询。重启服务后，内存表中的日志需要重新用 `sh setup.sh` 导入。

## 如何对照书中的数字

- [第 6 章五轮结果](evidence/ch6-runs.tsv)、[首轮时间线](evidence/ch6-timeline.tsv)、[固定快照的缓存对照](evidence/ch6-cache.tsv) 都是保存的记录。时间线只含首轮 Iceberg 请求。这里可以重算统计值，实验不会再次访问第 6 章的远程目录。
- [处理器](evidence/ch7-probe.tsv)、[执行计划](evidence/ch7-plans.txt)、[六轮统计](evidence/ch7-layouts.tsv) 和 [18 条请求](evidence/ch7-requests.tsv) 来自本章示例运行。两张 Iceberg 表直接访问 MinIO，计时前已预热元数据。示例中的 16 ms 和 7 ms 仅供对照。比较本机同一轮实验的结果。
- [计划行数](evidence/ch7-counts.tsv) 和 [进度上报](evidence/ch7-trace.tsv) 是另存的核对记录。`nested`、`outer` 分别表示内层和外层。`S` 为普通查询，`ES` 和 `ESplus` 分别为简短、详细计划。`memory` 和 `threads` 两份记录来自同一次独立去重测试。

## 7.18～7.25 选读与自动核对

按 Ctrl+D 退出客户端。在同一个终端里按 [tools.md](tools.md) 运行 7.18，再按需选择 7.19、7.20～7.21、7.22～7.23 或 7.24～7.25。每次重做一组示例前重新执行 7.18，取得新的查询 ID。绘图需要 curl、Perl 和网络。7.25 会下载并运行指定版本的 FlameGraph 脚本。

可选的自动检查只需要 Python 3.8 或更新版本的标准库。执行 `python3 verify.py` 会在新连接中重做 7.2～7.17 和行数核对，避免和手工计时同时运行。7.18 启动分片后还可运行 `python3 examples.py results/tools`，单独检查工具示例及补充查询，输出到指定目录。使用未占用的目录名。

结束后在本目录停止实验服务。

```sh
docker compose --profile lake down
```
