# 第七章　如何分析查询性能

[English](README.md)

第 6 章的日报在 MergeTree 上扫描 57,344 行，耗时中位数为 2 ms。Iceberg 只扫描 50,000 行，却用了 19 ms。先查清楚多出的 17 ms 花在了哪里，再来判断合并小文件能不能帮上忙。

| 想做什么 | 从哪里开始 | 需要的环境 |
| --- | --- | --- |
| 追查第 6 章的 17 ms | [五轮查询记录](evidence/ch6-runs.tsv)和[第一轮时间线](evidence/ch6-timeline.tsv) | 只需阅读文件 |
| 练习追踪查询 | [代码 7.1～7.13](tools.md) | 本机终端、Docker |
| 对比 25 个小文件和 2 个大文件 | 从下文的代码 7.14 开始 | 本机终端、Docker，无需先做小实验 |

## 先看看这 17 ms

### 是统计独立访客太慢了吗？

在[五轮记录](evidence/ch6-runs.tsv)里，每一对查询都统计同一天的访问量和独立访客数。按查询 ID 末尾的表名分组。`ms` 已经是毫秒，其余以 `_us` 结尾的时间列要除以 1,000 才能换算成毫秒。

| 五轮中位数 | MergeTree | Iceberg |
| --- | ---: | ---: |
| 查询耗时 `ms` | 2 ms | 19 ms |
| 分析查询 `analysis_us` | 0.303 ms | 10.614 ms |
| 读取处理器累计耗时 `readers_us` | 0.425 ms | 7.725 ms |
| 聚合处理器累计耗时 `agg_us` | 0.295 ms | 0.310 ms |

两边都有 50,000 行进入聚合，最后都返回 3 个站点。聚合耗时十分接近，分析查询时就已经相差约 10 ms。各行分别取中位数，多个处理器还可能同时工作，因此不能把各项相加。

### 只打开了两个文件，为什么有十次 GET？

在[第一轮 Iceberg 查询的时间线](evidence/ch6-timeline.tsv)里，`from_start_us` 表示事件距离查询开始经过了多少微秒。对应的查询 ID 是五轮记录中第一条数据的 `q.query_id`。

| 距查询开始 | 事件 |
| --- | --- |
| 0.198 和 4.237 ms | 向 REST 目录服务请求表信息，随后记录表的位置 |
| 6.698～12.337 ms | 下载表元数据 JSON 4 次、清单列表 2 次 |
| 13.499 和 13.679 ms | 下载 2 份清单，定位数据文件 |
| 16.131 和 17.357 ms | 出现 2 份 Parquet 文件的下载记录 |

8 次元数据下载共 29,089 字节，2 次数据文件下载共 416,300 字节，合计与 `s3_B` 的 445,389 字节相符。五轮中，第一条 Parquet 下载日志出现的时间中位数为 15.913 ms。日志告诉我们查询什么时候开始接触数据文件，无法单独量出网络等待时间。

**作者另做的缓存对照**　[第 6 章副本上的六轮测试](evidence/ch6-cache.tsv)固定了同一快照。标签末位 0 表示关闭元数据缓存，1 表示开启。跳过预热的第 0 轮，余下六轮交替顺序。两组都打开两个数据文件。开启缓存后，每次命中 7 次，GET 从 10 次降为 3 次，耗时中位数从 23 ms 降至 13 ms。这组实验有自己的基准，不能据此推算原来 17 ms 中有多少花在读取元数据上。

## 小实验（7.1～7.13）

准备一个 Bash 或 Zsh 终端和支持 `up --wait` 的 Docker Compose。以下命令都在本文件所在的 `chapter-7` 目录运行。首次启动可能需要下载固定版本的 ClickHouse 26.8.6.5 和 MinIO 镜像。实验不向主机开放端口，也无需安装本机 ClickHouse。

按顺序运行 [tools.md](tools.md) 的代码块。如果已经在 `chapter-7` 里，略过第一个 `cd`。重跑已经记录过的查询之前，先执行 7.1 的 `demo=` 那一行换个前缀。7.5 和 7.6、7.7 和 7.7a、7.12 和 7.13 各自使用同一次查询的 ID，配对步骤之间请保留前缀。

- **7.4**　用休眠查询观察等待时间如何与执行时间重叠，再回头看第 6 章的 `agg_us`。
- **7.5～7.6**　用 300 万个不同的数字模拟独立访客。对照同一次查询的[四次内存采样](evidence/ch7-memory.tsv)和[线程记录](evidence/ch7-threads.tsv)。书中的第三次采样约为 132 MB，第四次仅约 23 MB，峰值却达到约 172 MB。采样时机不同，曲线也会不同。
- **7.7～7.7a**　核对两个分片的查询 ID 与 `root = 0` 的两条记录是否对应。
- **7.9～7.11**　比较索引选中的 2 个 granule、扫描的约 2,048 行和过滤后剩余的 1,024 行。
- **7.12～7.13**　另用 3 亿个数字做哈希计算。绘图需要 curl、Perl 和访问 raw.githubusercontent.com 的网络条件。若无法采样或下载，直接读图 7.1，继续做 7.14。

也可以用 Python 3.8 或更高版本自动运行小实验。脚本只使用标准库。

```sh
docker compose up -d --wait
python3 examples.py results/tools
```

在 `results/tools` 下查看 `processes.txt`、`metrics.txt`、`threads.txt`、`cluster.txt`、`worker-processors.txt`、`samples.txt` 和 `stacks.txt`。若用自动生成的调用栈绘图，先执行 `cp results/tools/stacks.txt cpu-folded.txt`，再从 7.13 的 `fg_repo=` 那行继续。

## 日报实验（7.14～7.25c）

第 6 章当天原本就只有两个数据文件。下面换成合成数据，看看元数据预热后文件布局有什么影响。实验直接访问本机 MinIO，无需启动第 6 章的目录服务或下载数据。准备好 Docker Compose 和 Bash 或 Zsh，在 `chapter-7` 目录运行代码 7.14。

```sh
sh setup.sh
docker compose exec coordinator clickhouse-client -d chapter7
```

先运行第一行。脚本启动或复用协调节点和 MinIO，重建 `chapter7` 数据库中的实验表。每次初始化都会使用新的对象路径。对象存储账号仅供本地实验使用。确认 `day_files` 为 25 和 2，看到 `Chapter 7 ready` 后再运行第二行。

| 表 | 总行数 | 文件总数 | 7 月 15 日的文件数 | 当天每个文件的行数 |
| --- | ---: | ---: | ---: | ---: |
| lake_small | 300,000 | 35 | 25 | 2,000 |
| lake_compact | 300,000 | 12 | 2 | 25,000 |

**看到 `coordinator :)` 后，在同一个客户端里完成下表。** 每次复制一段 SQL，一直选到末尾的英文分号，粘贴后按回车。会话里保存着计时起点和参考日报，重连后需要从 7.15 重新计时。

| 代码 | 从哪里复制 | 看什么 |
| --- | --- | --- |
| 7.15、7.16 | [steps.sql](sql/steps.sql) | 依次各执行一次。站点 0 有 45 次访问、45 名访客。`same_report` 应为 1。 |
| 7.17 | [steps.sql](sql/steps.sql) | 整段只运行一次。十条查询已包含五轮，第 2、4 轮交换顺序。`FORMAT Null` 显示 0 行正常。 |
| 7.18 | [profile.sql](sql/profile.sql) | 每组 5 次，比较 `median_ms` 和扫描行数。 |
| 7.19～7.21 | [profile.sql](sql/profile.sql) | 查找 `Granules: 7/37`，确认 Iceberg 读取和聚合之间传递了 50,000 行，找出读取处理器的名称。 |
| 7.22、7.23 | [profile.sql](sql/profile.sql) | 各有 10 行。选同一条 `ch7-small` 的 ID，对照文件数、缓存命中、读取耗时和输出行数。 |
| 7.24 | [profile.sql](sql/profile.sql) | 确认两种布局是 25 × 2,000 和 2 × 25,000。 |
| 7.25a、7.25b | [steps.sql](sql/steps.sql) | 单独执行 7.25a。确认 `same_report = 1` 后，整段执行 7.25b 一次。 |
| 7.25c | [steps.sql](sql/steps.sql) | 三组各 5 次。后三列中出现 `NULL` 表示组内读数有变化。可重查 7.22、7.23 查看全部 15 条记录。 |

[report.sql](sql/report.sql) 是共用的日报模板，[setup.sql](sql/setup.sql) 定义本地表和视图 `timed_runs`，[check.sql](sql/check.sql) 校验数据。三份文件都由初始化脚本调用。执行 `SHOW CREATE TABLE day_small;` 可以查看小文件表实际使用的日报 SQL。

### 怎样解读结果

[书中保存的 15 次计时](evidence/ch7-requests.tsv)里，MergeTree 扫描 57,344 行，耗时中位数为 3 ms。两张 Iceberg 表都扫描 50,000 行。把 25 个文件换成 2 个后，中位数从 15 ms 降至 10 ms，读取的字节数从 332,737 减至 265,998。编码和元数据组织也随之变化，无法从这 5 ms 推算单次 GET 的代价。

先用 7.22 看 `ch7-small`。`requested_cache` 来自 `Settings['use_iceberg_metadata_files_cache']`，应为 0。`metadata_hits` 来自 `ProfileEvents['IcebergMetadataFilesCacheHits']`。正数说明查询复用了元数据。零命中也可能只是没有找到缓存内容。做完 7.25c 再查 7.22，比较 `ch7-compact`。书中两者分别命中 40 和 17 次，打开 25 和 2 个文件。

为什么设置为 0 还能命中？7.14 的 [setup.sql](sql/setup.sql) 在建表前将设置改为 1，初始化和校验预热了元数据。[本章使用的 ClickHouse 版本](https://github.com/ClickHouse/ClickHouse/blob/v26.8.6.5-lts/src/Storages/ObjectStorage/DataLakes/Iceberg/IcebergMetadata.cpp#L940-L960)在初始化表的元数据对象时保存了缓存引用。7.15 在另一个会话将设置改成 0，已有的表仍然能使用缓存。

### 作者另做的实验：从建表起关闭缓存

主实验无需改动。下面是[同一批文件上的交叉对照](evidence/ch7-binding.tsv)。标签中的 `create` 是初始化时的设置，`read` 是查询时的设置，最后一位是重复编号。另见[两次重新初始化的结果](evidence/ch7-init.tsv)。

| 初始化时 | 查询时 | 小文件表命中次数 / GET 次数 | 大文件表命中次数 / GET 次数 |
| --- | --- | --- | --- |
| 1 | 0 或 1 | 40 / 25 | 17 / 2 |
| 0 | 0 或 1 | 0 / 65 | 0 / 19 |

如需自行复测，另复制一份实验目录，在新终端执行 `export COMPOSE_PROJECT_NAME=book498-ch7-cold`，把副本 `sql/setup.sql` 里的 `use_iceberg_metadata_files_cache = 1` 改为 0，从 7.14 开始，保留 7.15 的 0。用 7.18、7.22、7.23 和 7.25c 查看结果。`verify.py` 检查的是原来的预热场景。复测完毕在这个新终端里清理副本的容器。

## 选做　为什么 7.20 会出现三个行数？

1. 在执行计划中，`ReadFromObjectStorage` 输出和 `Aggregating` 输入都是 50,000 行，聚合生成 1,000 个分组。
2. 顶部 `Read` 来自[内部 SELECT 的 SelectedRows](https://github.com/ClickHouse/ClickHouse/blob/v26.8.6.5-lts/src/Interpreters/InterpreterExplainQuery.cpp#L1373-L1416)。[独立跟踪记录](evidence/ch7-trace.tsv)里的 `check7-S` 显示，内外两层各上报 25 × 2,000 行，合计 100,000 行，聚合只收到一次数据。
3. 客户端底部的 `Processed` 还计入了 37 行计划文本，50,000 + 37 = 50,037，显示为 50.04 千行。

在 7.20 后、退出客户端之前，把 [row_counts.sql](sql/row_counts.sql) 整段粘贴到当前客户端。它用单独的标签记录查询，不会增加计时次数。重复运行只显示每个标签最新的记录。对照[书中结果](evidence/ch7-counts.tsv)看最后三行。

| 请求 | read_rows | result_rows | 完整请求的 SelectedRows | opened |
| --- | ---: | ---: | ---: | ---: |
| 普通日报 | 50,000 | 1,000 | 100,000 | 25 |
| 简短计划 | 50,037 | 37 | 100,037 | 25 |
| 详细计划 | 50,056 | 56 | 100,056 | 25 |

摘要在生成计划文本之前取数。完整请求还包含计划文本，详细计划多了 19 行，`read_rows` 也恰好多了 19。版本和展示选项都会影响计划长度。比较日报扫描行数时，直接看 7.18 或 7.22 中普通计时请求的 `read_rows`，不要把上述差值或倍数套用到其他查询上。

## 常见问题

| 遇到的情况 | 处理方法 |
| --- | --- |
| 启动时有 `Delay accounting is not enabled` 或 `Linux transparent hugepages` 警告 | 只要出现 `coordinator :)` 就可以继续。实验用不到内核 I/O 等待计数，无需调整系统设置。 |
| 初始化失败或没有提示符 | 在本机查看 `docker compose --profile lake ps` 和 `docker compose logs --tail 60 coordinator storage`。 |
| 按回车只换行 | 如果已粘贴完整代码且还没出现 `Query id`，在空行输入 `;` 并回车。已经出现 `Query id` 就等提示符返回。 |
| 断开连接 | 用 7.14 的第二行重连，从 7.15 重建临时表并重新计时。新起点会排除旧记录，无需重新造数。不要同时运行两组计时。 |
| `same_report = 0` | 先停止计时，核对当前数据库是否为 `chapter7`，是否有其他窗口重建了实验表。如果表已重建，重连后从 7.15 开始。 |
| 不确定是否执行过计时，或计时次数不对 | 重查 7.18。仍然不对时，重连并从 7.15 重新开始，避免直接补跑某条计时查询。 |
| 7.22 或 7.23 缺行 | 先重跑 7.18 刷新日志，再查两份明细。显示的是 ID 前八位，关联使用完整 ID。 |
| 7.22 找不到列 | 旧版 `timed_runs` 可能缺少缓存列。保存需要的结果，退出客户端，用新版实验包重新执行 7.14。 |
| 内存样本少于两条 | 按 7.1 更新 `demo`，在 7.5 缩短采样间隔后重试。7.6 沿用更新后的 ID。 |
| 大文件没有更快 | 先核对 7.24 的文件数、7.22 的实际打开数与缓存命中、7.23 的 50,000 行输出。计时和 GET 次数会波动，速度提升并非实验通过的条件。 |

## 自动复测与清理

在空提示符按 Ctrl+D 退出客户端。在本机 `chapter-7` 目录运行 `python3 verify.py`，可在初始化完成后另开会话自动执行 7.15～7.25c。脚本检查报表、计时顺序、查询 ID、行数、文件数和缓存命中，最后打印三组计时结果。自动复测的耗时可能与手动结果不同。

在终端运行 `docker compose --profile lake down` 移除本实验的容器。如果还要移除本实验的匿名数据卷，使用 `docker compose --profile lake down -v`。
