# 第七章　如何分析查询性能

[English](README.md)

为什么同一份日报在 Iceberg 上读的行数更少，耗时却可能更长？本章只用一个 Bash 或 Zsh 终端和支持 `up --wait` 的 Docker Compose。在含本文件的 chapter-7 目录开始。首次运行可能需要联网拉取 ClickHouse 26.8.6.5 和 MinIO 的固定镜像。无需安装本机 ClickHouse、搭建目录服务或下载第六章数据。实验不向主机开放端口。

## 1. 小实验，代码 7.1～7.13

从 [tools.md](tools.md) 按顺序复制到同一个终端。已经进入 chapter-7 时略过第一行 `cd chapter-7`。先核对版本。7.7 完成后，直接运行 7.7a。它会通过协调节点到两个分片查处理器日志，自动排除取表结构的请求。核对输出中的两个分片 ID 都出现在 7.7 的 `root = 0` 行。完成后保留集群，继续做 7.14。只做日报实验可以直接看第 2 节。

也可以用 Python 3.8 及以上版本的标准库自动执行小查询和检查。

```sh
docker compose up -d --wait
python3 examples.py results/tools
```

在 results/tools 下查看 processes.txt、cluster.txt、worker-processors.txt、samples.txt 和 stacks.txt。最后一个文件是 3 亿行查询的 CPU 折叠栈。若要绘图，执行 `cp results/tools/stacks.txt cpu-folded.txt` 后，从 7.13 的 `fg_repo=` 那行继续。绘图需要 curl、Perl 和访问 raw.githubusercontent.com 的网络条件。若无法采样或下载，直接读图 7.1，继续做 7.14。

## 2. 日报实验，代码 7.14～7.25c

在本机终端执行一次 7.14。初始化会启动或复用协调节点、启动 MinIO，重建 chapter7 数据库中的实验表。等到看到 `Chapter 7 ready`，且 `day_files` 两行分别为 25 和 2，才执行第二行。

```sh
sh setup.sh
docker compose exec coordinator clickhouse-client -d chapter7
```

实验沿用第六章的六个日期和日报定义，本地生成固定的合成数据。两张 Iceberg 表只有 7 月 15 日的文件布局不同。每次初始化都使用新的对象路径。对象存储账号仅供本地实验使用。

| 表 | 总行数 | 文件总数 | 7 月 15 日文件数 | 当天每个文件的行数 |
| --- | ---: | ---: | ---: | ---: |
| lake_small | 300,000 | 35 | 25 | 2,000 |
| lake_compact | 300,000 | 12 | 2 | 25,000 |

连接后，如果只看到 `Delay accounting is not enabled` 或 `Linux transparent hugepages` 的警告，出现 `coordinator :)` 后就可继续。本章不依赖内核 I/O 等待计数，无需运行警告中的 sudo 命令或更改大页设置。若初始化报错或没出现提示符，先看 `docker compose --profile lake ps` 和 `docker compose logs --tail 60 coordinator storage`。

**始终使用这个客户端。** 逐段复制到最后一个英文分号，一次粘贴整段并按回车。若回车只换行，确认整段已贴全且还没出现 Query id，在空行单独输入 `;` 再回车。若已经出现 Query id，先等提示符回来。拿不准计时是否执行过，先查 A，别重贴计时块。终端无法整段粘贴时，可改用文末的自动复核。

| 从哪里复制 | 执行顺序 | 核对结果 |
| --- | --- | --- |
| [steps.sql](sql/steps.sql) | 7.15、7.16 各一次 | 第一行是站点 0，45 次访问、45 名访客。校验为 1 |
| steps.sql | 7.17 整段只贴一次 | 已排好五轮十条查询，第 2、4 轮换序。FORMAT Null 显示 0 行正常 |
| [profile.sql](sql/profile.sql) | 7.18（A） | 两组各五次，比较读量和中位耗时 |
| profile.sql | 7.19～7.21 | 7.19 找 7/37。7.20 核对读端输出和聚合输入各 50,000 行。7.21 找到读端名称 |
| profile.sql | 7.22（B）、7.23（C）、7.24（D） | B、C 各 10 行。按 ID 对照，核对 B 最后两列的缓存设置和命中。D 核对 25 × 2,000 和 2 × 25,000 |
| steps.sql | 7.25a 单独执行，确认返回 1 | 7.25b 的五条计时语句整段只贴一次 |
| steps.sql | 7.25c 执行一次 | 直接得到三行汇总，runs 都应为 5。某个读量出现 NULL 表示五次之间有变化 |
| profile.sql | 需要看明细时重跑 B、C | 各 15 行。可以安全重查 A、B、C 或 7.25c |

[report.sql](sql/report.sql) 是共用模板，[setup.sql](sql/setup.sql) 定义本地表和查询 system.query_log 的视图 timed_runs，[check.sql](sql/check.sql) 校验数据。这三份都由初始化脚本自动执行。在客户端执行 `SHOW CREATE TABLE day_small;` 可以查看小文件视图实际使用的日报 SQL。

### 第 6 章的 17 ms 差在哪里

先读[当时的五轮记录](evidence/ch6-runs.tsv)和[第一条 Iceberg 请求的时间线](evidence/ch6-timeline.tsv)。两边读端都交出 50,000 行，返回 3 个站点。MergeTree 扫描了 57,344 行，中位耗时 2 ms。Iceberg 只扫了 50,000 行，却用了 19 ms。两边的查询分析耗时中位数为 0.303 和 10.614 ms，聚合处理器累计时间则为 0.295 和 0.310 ms。各项独立取中位数，工作可能重叠，不能相加。

第一轮 Iceberg 请求耗时 19 ms。从请求开始到以下各条日志，时间线的 `from_start_us` 除以 1,000 就是毫秒数。

| 时点 | 日志事件 |
| --- | --- |
| 0.198、4.237 ms | 请求 REST 目录服务，随后记录表的位置 |
| 6.698～12.337 ms | 表元数据 JSON 下载 4 次，快照清单列表下载 2 次 |
| 13.499、13.679 ms | 下载两份清单 |
| 16.131、17.357 ms | 出现两份 Parquet 数据文件的下载记录 |

8 次元数据下载共 29,089 字节，2 次数据下载共 416,300 字节，合计与日志的 10 次 GET、445,389 字节相符。五轮首次出现 Parquet 下载记录的时点中位数为 15.913 ms。仅凭扫描行数看不到定位文件的工作。这些时点无法直接拆分 17 ms，也无法单独量出网络等待。

[第 6 章副本上的独立对照](evidence/ch6-cache.tsv)固定同一快照，标签末位 0 表示关闭元数据缓存，1 表示开启。跳过预热的第 0 轮，余下六轮交替顺序。两边都打开两个数据对象。开启后每次命中 7 次，GET 从 10 降为 3，中位耗时从 23 ms 降至 13 ms。两次实验各有自己的基线。第 7 章直接访问 MinIO，合成日报有 1,000 个站点，观察预热后不同文件布局的影响。

### 7.15 的设置和 7.22 的实际命中

7.14 的 [setup.sql](sql/setup.sql) 在建表前将 `use_iceberg_metadata_files_cache` 设为 1。初始化和校验已经访问过元数据。[ClickHouse 26.8.6.5 的实现](https://github.com/ClickHouse/ClickHouse/blob/v26.8.6.5-lts/src/Storages/ObjectStorage/DataLakes/Iceberg/IcebergMetadata.cpp#L940-L960)在初始化元数据对象时保存缓存引用。7.15 在另一个会话把开关设为 0。观察 B 的同一行。

- `requested_cache` 取自 `Settings['use_iceberg_metadata_files_cache']`，应显示 0。
- `metadata_hits` 取自 `ProfileEvents['IcebergMetadataFilesCacheHits']`。正数表明读到了缓存。零命中可能是缓存未启用，也可能是没有命中。只看 Iceberg 行。
- 第一次查 B，看 `ch7-small`。做完 7.25c 再查 B，加入 `ch7-compact`。在[书中这次计时](evidence/ch7-requests.tsv)里，小文件和合并布局的每条请求分别命中 40 和 17 次，打开 25 和 2 个数据对象。`id` 是 B、C 都显示的八位前缀。读者本机的 ID 和耗时会不同。

| 初始化设置 | 查询设置 | 小文件表命中 / GET | 合并表命中 / GET |
| --- | --- | --- | --- |
| 1 | 0 或 1 | 40 / 25 | 17 / 2 |
| 0 | 0 或 1 | 0 / 65 | 0 / 19 |

这是[对同一批文件交叉设置开关](evidence/ch7-binding.tsv)的独立结果。`create` 是初始化设置，`read` 是查询设置，末位是重复编号。另见[两次从头初始化的对照](evidence/ch7-init.tsv)。命中次数和 GET 的关系取决于这套文件和读取方式。若要做关闭缓存的对照，在一份独立实验副本中把初始化语句的 1 **改为** 0，使用独立的 Compose 项目名，从 7.14 重新初始化，保留 7.15 的 0。`verify.py` 针对书中的预热场景，关闭缓存的对照改用 A、B、C 和 7.25c 核对。无需清空系统缓存。

若 B 提示找不到列，请确认已使用新版实验包执行 7.14 第一行。旧的 `timed_runs` 没有这两列。保存需要的结果，退出旧客户端，重新初始化后从 7.15 开始。

### 7.20 的三个行数

1. 沿计划查看 `ReadFromObjectStorage` 输出与 `Aggregating` 输入，两处都是 50,000 行，最终产生 1,000 个分组。
2. 顶部 `Read` 取[内部 SELECT 的 SelectedRows](https://github.com/ClickHouse/ClickHouse/blob/v26.8.6.5-lts/src/Interpreters/InterpreterExplainQuery.cpp#L1373-L1416)。[独立跟踪记录](evidence/ch7-trace.tsv)中，`check7-S` 的内外两层各上报 25 × 2,000 行，合计 100,000。`check7-ES` 和 `check7-ESplus` 的外层统计还包含生成计划的 37 和 56 行。聚合实际只收到一批。S3 的读取字节数应查 B。
3. 客户端底部 `Processed` 取查询进度。短计划的 37 行文本也计入进度，50,000 + 37 = 50,037，显示为 50.04 千行。

**选做**　在 7.20 后、退出客户端前，把 [row_counts.sql](sql/row_counts.sql) 整段粘贴到原客户端。该文件使用独立标签，可重复运行，最后只列每种标签的最新请求。[本次结果](evidence/ch7-counts.tsv)如下。

| 请求 | read_rows | result_rows | 完整请求的 SelectedRows | opened |
| --- | ---: | ---: | ---: | ---: |
| 普通日报 | 50,000 | 1,000 | 100,000 | 25 |
| 短计划 | 50,037 | 37 | 100,037 | 25 |
| 详细计划 | 50,056 | 56 | 100,056 | 25 |

计划多了 19 行，进度也增加 19 行，打开的对象数不变。顶部摘要在计划文本生成前取数。版本和展示选项会影响计划长度。比较日报用 A 或 B 里普通计时请求的 `read_rows`。不要把减去结果行数或除以二推广到其他查询。

### 结果与书中不同时

- 断开会话后用 7.14 第二行重连，从 7.15 重建临时表并重新计时。旧记录会被新的开始时间排除，无需重新造数。请勿同时运行两组计时。
- 校验为 0 时先检查当前数据库和样例表是否刚被重建。整段计时中途停止或次数不对时，先重查 A。仍然不对就重连，从 7.15 重新计时，避免改变轮次顺序。B 或 C 缺行时先重查 A 刷新日志。显示的 ID 只取前八位，C 按完整 ID 关联。
- 读端应输出 50,000 行。本例 MergeTree 通常扫描七个粒度，共 57,344 行。两张 Iceberg 表均裁剪 10 个文件，分别打开 25 个和 2 个。若不一致，先查 D。GET 次数和毫秒数可以波动，跑得更快不是通过条件。
- 两张 Iceberg 表写入同一批排好序的访问记录。批次不同也会改变文件元数据和编码后的字节数。实验无法推算单次 GET 的固定代价，也不能还原第六章原始计时的全部差距。

### 独立复核和清理

在空提示符按 Ctrl+D 退出。在本机的 chapter-7 目录运行 `python3 verify.py`，可自动执行 7.15～7.25c。它会另开会话，核对报表、计时顺序、文件数、缓存命中和请求 ID，打印独立复测的三行汇总。计时可与手动结果不同。执行 `docker compose --profile lake down` 移除实验容器。如需同时移除本实验的匿名数据卷，改用 `docker compose --profile lake down -v`。
