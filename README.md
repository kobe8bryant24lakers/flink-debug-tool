# Flink State Lens

仓库名：`flink-debug-tool` · [MIT License](LICENSE)

Flink 状态分析工具，提供离线桌面版和可部署在服务器的浏览器版。导入 checkpoint/savepoint，像查看 dump 一样定位到算子、子任务、状态文件和状态数据，支持按条件读取和分页浏览。当前适配 **Flink 1.20 + RocksDB**，依赖锁定 1.20.5；使用 Java 17+、Maven 和 Swing/JDK HTTP 服务。

## 服务器 / 浏览器版

团队可在远端服务器部署一份服务，通过浏览器上传业务 JAR、填写 MinIO endpoint、Bucket 和快照目录（或 `_metadata` 对象路径），在服务器上下载并解析快照。自动按 metadata 引用拉取 shared/private 等文件；提供算子/子任务选择、状态 Schema、解码数据、原始 HEX、条件筛选和连续分页。业务 JAR 可上传多个依赖，无需在浏览器或服务器安装 Flink 集群。

源码部署（需要 Docker 和 Compose，无需本机 Java/Maven/Node.js）：

```sh
./deploy/server/start.sh
```

也可从 [服务器版 Release](https://github.com/kobe8bryant24lakers/flink-debug-tool/releases/tag/server-v0.1.0) 下载 ZIP，解压并运行其中的 `./start.sh`。脚本首次运行会生成共享访问令牌；打开显示的地址，在页面输入令牌。默认只绑定服务器的 `127.0.0.1:8080`；远程访问可通过 SSH 隧道或配置 HTTPS 反向代理。具体绑定、资源限制、MinIO 权限和升级方式见 [服务器部署说明](deploy/server/README.md)。

服务器版面向受信任的内部团队：上传的业务 JAR 会参与类加载，应与运行 Flink 作业代码同样受信任。访问令牌和 MinIO 密钥不保存在浏览器持久存储中；分析会话会过期清理。桌面版仍直接使用手动下载的本地文件。

已有 Java 17+ 时也可以启动同一个 JAR：

```sh
export FLINK_DEBUG_TOKEN='<至少 16 字符的随机令牌>'
java -Djava.awt.headless=true -jar target/flink-debug-tool-0.1.0-SNAPSHOT-desktop.jar \
  --server --bind 127.0.0.1 --port 8080 --work-dir ./flink-debug-work
```

## 下载和启动

从 [GitHub Releases](https://github.com/kobe8bryant24lakers/flink-debug-tool/releases/latest) 选择对应文件。桌面 ZIP 自带 Java 运行时，解压后可以离线打开，无需另装 Java、Maven 或 Flink。

| 平台 | 下载文件 | 启动方式 |
| --- | --- | --- |
| Windows 10（1903 或更新版本）/11 x64 | `flink-debug-tool-<版本>-windows-x64.zip` | 解压整个 ZIP，双击 `Flink State Lens.exe`。请保留同目录的 `app` 与 `runtime`。 |
| macOS Apple Silicon | `flink-debug-tool-<版本>-macos-arm64.zip` | 解压，打开 `Flink State Lens.app`。 |
| macOS Intel | `flink-debug-tool-<版本>-macos-x64.zip` | 解压，打开 `Flink State Lens.app`。 |
| 已有 Java 的用户 | `flink-debug-tool-<版本>.jar` | 在终端执行 `java -jar flink-debug-tool-<版本>.jar`；需要 Java 17 或更高版本。在 Windows 上使用 x64 Java。 |

发布包未使用商业代码签名证书。首次打开时，Windows 或 macOS 可能提示发布方无法验证；可用 Release 中的 `SHA256SUMS.txt` 校验下载文件。若 macOS 阻止打开已校验的应用，请参照 [Apple 的打开说明](https://support.apple.com/102445)。

Windows 上优先使用桌面 ZIP。若要排查 JAR 启动问题，请在 PowerShell 中运行 `java -version`，进入 JAR 所在目录后用 `java -jar flink-debug-tool-<版本>.jar` 启动，以便看到完整错误。用相对文件名可避开 Java 启动器解析中文绝对路径时的系统代码页问题。源码构建请选择包含依赖的 `*-desktop.jar`。

## 构建与运行

```sh
mvn -B -ntp clean package
java -jar target/flink-debug-tool-0.1.0-SNAPSHOT-desktop.jar
```

启动时直接打开快照目录或 `_metadata` 文件：

```sh
java -jar target/flink-debug-tool-0.1.0-SNAPSHOT-desktop.jar --open /data/savepoint
```

也可以省略 `--open`，直接将快照路径作为唯一参数。

`--open` 可同时使用 `--map` 和 `--jar`，在导入时预先设置本地路径映射与原作业依赖：

```sh
java -jar target/flink-debug-tool-0.1.0-SNAPSHOT-desktop.jar \
  --open /data/job-id/chk-42 \
  --map 's3://bucket/checkpoints/job-id=/data/job-id' --jar /data/job.jar
```

首次构建需要下载依赖；打包后的桌面 JAR 包含依赖，可离线运行。无需连接生产 Flink 集群。

如果使用项目内依赖缓存：

```sh
mvn -B -ntp -Dmaven.repo.local=.maven-repo package
```

从源码构建 Windows 发布包时，需要用 Release 模式的 RocksDB JNI 替换 Maven 依赖内的调试版 DLL。参考 [原生打包工作流](.github/workflows/release.yml) 的 Windows 步骤：先执行 `packaging/windows/build-rocksdb.ps1`，再执行 `mvn -B -ntp -Pwindows-native verify`，最后运行 `scripts/package-windows.ps1`。原生包分别在 Windows x64、macOS Apple Silicon 和 macOS Intel 上构建及验证。推送 `vX.Y.Z` 标签会在全部验证通过后创建带 JAR、三个 ZIP 和 SHA-256 校验值的 GitHub Release 草稿。

## 使用流程

1. 手动下载快照及其引用的全部状态文件。增量 RocksDB checkpoint 往往需要 job 目录下的 `shared` 文件，单独下载 `chk-N/_metadata` 不够。
2. 打开快照目录或 `_metadata` 文件。先查看文件完整性，再选择左侧算子、子任务。树中优先显示元数据中的算子名称，其次为 UID；缺失时显示“未命名算子”和短 hash。悬停可查看完整名称、UID 和 operator hash。
3. 如果原文件地址仍是 HDFS/S3 URI，设置“原 URI 前缀 → 本地目录”映射，再重新导入。工具不访问远端，不按文件名猜测映射。
4. 点击算子会展开子任务，并展示该算子的文件引用。**选择具体子任务，再点击“加载数据”**，同时加载“状态 Schema”和“状态数据”。可按状态名、Key、Value、Map key 和 timer 时间范围筛选；条件在读取状态文件时执行，不受当前页内容限制。修改后点击数据页的“应用筛选”。使用上一页、下一页浏览其余记录。切换选择或修改筛选条件会使旧页失效；取消或失败的翻页会保留同一条件下已成功加载的页。数据页可直接打开诊断，导入诊断和当前查询诊断会分别标注。
5. “状态 Schema”显示状态类型和序列化器；“状态数据”展示 Key、Map key、Value、Namespace、TTL 最近访问时间、timer 时间和类型，同时保留原始 HEX 与逐条解码结果。桌面 timer 条件可输入 Unix 毫秒整数或带偏移量的 ISO 8601 时间（如 `2026-01-01T00:00:00Z`），精度为毫秒；时间列按数值排序，悬停显示 UTC。双击单元格可查看和复制完整已返回的纯文本；表格排序和 CSV 导出只针对当前页。“业务状态查询”使用 State Processor API / DataStream BATCH，填写状态名和原始类型后，在本机读取整个算子。
6. Flink `PojoSerializer` 的对象解码可添加原作业 JAR 及相关依赖，恢复快照所记录的类型。缺失类、Kryo 或自定义序列化器可能只能返回原始 HEX 或部分解码结果，请以每行的“解码结果”为准。标准业务查询仅支持界面列出的基本类型和默认 namespace。

例如，远端快照引用 `s3://bucket/checkpoints/job-id/shared/a.sst`，本地保留如下结构：

```text
/data/job-id/
  chk-42/_metadata
  shared/a.sst
  ...其他被引用的文件
```

映射 `s3://bucket/checkpoints/job-id` 到 `/data/job-id`，导入 `/data/job-id/chk-42`。

## 命令行

```sh
java -jar target/flink-debug-tool-0.1.0-SNAPSHOT-desktop.jar --help
java -jar target/flink-debug-tool-0.1.0-SNAPSHOT-desktop.jar \
  --inspect /data/job-id/chk-42 \
  --map 's3://bucket/checkpoints/job-id=/data/job-id'
java -jar target/flink-debug-tool-0.1.0-SNAPSHOT-desktop.jar \
  --preview /data/savepoint --operator 0123456789abcdef0123456789abcdef --subtask 0 --limit 200
java -jar target/flink-debug-tool-0.1.0-SNAPSHOT-desktop.jar \
  --preview /data/savepoint --operator 0123456789abcdef0123456789abcdef --subtask 0 \
  --state order-map --key-contains alice --map-key-contains pending --limit 200 --offset 0
java -jar target/flink-debug-tool-0.1.0-SNAPSHOT-desktop.jar \
  --preview /data/savepoint --operator 0123456789abcdef0123456789abcdef --subtask 0 \
  --timer-from 1700000000000 --timer-to 1800000000000 --limit 200
java -jar target/flink-debug-tool-0.1.0-SNAPSHOT-desktop.jar \
  --query /data/savepoint --operator 0123456789abcdef0123456789abcdef \
  --state order-count --kind VALUE --key-type STRING --value-type LONG --limit 200
```

`--operator` 使用快照实际的 32 位 operator ID hash；示例中的值是占位符。CLI 输出 JSON，`--jar`、`--map` 可重复。

分页条件在后台读取时执行：`--state` 精确匹配状态名，`--key-contains`、`--value-contains`、`--map-key-contains` 为区分大小写的子串匹配，多个条件使用 AND；`--timer-from`、`--timer-to` 为包含端点的时间戳范围，单位毫秒。Map key 条件只匹配 MapState，timer 范围只匹配 timer。

每页最多 1000 条，同时使用 32 MiB 的解码文本保留预算；大记录可能让每页条数减少，仍可继续翻页。使用响应的 `page.nextOffset` 继续请求，其他条件保持一致，不要假定下一页 offset 一定增加所配置的每页条数。`page.offset`/`nextOffset` 是符合条件记录的位置；`page.scanned` 是本次请求检查的记录数，不是整个状态的总条数。只有 `page.hasMore=false` 且 `page.complete=true` 才表示该子任务在所选范围内已遍历完。存在不支持的布局、解码失败或无法判定的筛选字段时，会保留 RAW 或警告，并标记 `complete=false`。

桌面在同一次导入中，对单个 RocksDB 增量句柄复用一份私有副本。使用相同条件连续点“下一页”时，从上一页找到的第一条未返回记录继续，避免重复复制文件和扫描前面的记录。上一页、跳到其他偏移、变更筛选、独立 CLI 调用及 canonical savepoint 仍可按偏移读取。每次复用前检查引用文件；若文件被修改或缺失，会丢弃旧副本及续读位置。下载内容有变时，建议重新导入并从第一页读取。

没有现成快照时，可用 Flink 生成一个真实的示例 savepoint，再在界面导入：

```sh
java -jar target/flink-debug-tool-0.1.0-SNAPSHOT-desktop.jar --create-example /tmp/state-lens-example
```

目录必须尚不存在。示例包含 `order-count`（ValueState LONG）、`order-values`（ListState LONG）、`order-map`（MapState STRING → LONG），key 类型为 STRING；`alice` 累计 12、`bob` 累计 3。这些数据用于验证工具，不是用户作业的状态。

## 当前能力和边界

| 功能 | 能力 |
|---|---|
| `_metadata` | checkpoint ID、格式版本、operator hash、并行度、max parallelism、subtask handle；元数据实际保存名称/UID 且运行时 API 可读取时显示名称/UID |
| 文件检查 | 本地路径映射、文件缺失、声明/实际大小、shared/private/meta 引用 |
| 状态数据 | Canonical keyed snapshot（含 Snappy）、RocksDB incremental handle，按状态及解码字段筛选、每页最多 1000 条且可连续翻页；支持可识别布局的 Value/Reducing/Aggregating、MapState、标准 scalar、Flink PojoSerializer（需要对应作业 JAR）、内置 TTL 包装和常用 timer；窗口状态支持 `TimeWindow` / `GlobalWindow` 命名空间，识别 canonical MapState 的 null；保留原始 HEX 和逐条解码结果 |
| Timer | Flink `TimerSerializer` 的 event-time / processing-time 队列，展示 Key、Namespace、存储的毫秒时间戳；支持基础 Key 及 Void、基础类型、TimeWindow、GlobalWindow namespace；类型仅按 Flink 保留队列前缀识别，未知队列类型留空 |
| 业务查询 | State Processor API + 本地 DataStream BATCH，Value/List/Map 的标准类型、默认 namespace |
| 原文件保护 | 文件只读；RocksDB 原始预览使用私有临时副本，快照切换或关闭时清理。业务查询单独复制，查询结束时清理 |
| 导出 | 元数据报告 JSON 包含当前页使用的筛选条件；CSV 导出当前状态页。数据包含 Map key、存储的 TTL 时间戳、timer 时间/类型、解码结果和原始 HEX |

业务查询对 native savepoint/aligned checkpoint 为实验性支持；不支持 unaligned checkpoint 的业务查询。窗口 namespace、TTL/custom serializer 的高层业务查询、changelog、状态修改、跨快照 diff、全量 SQL 尚未实现。原始预览对 Kryo、自定义序列化器、ListState 和未知 timer 序列化器等布局仍可能返回 `RAW`；失败或部分解码不会把未知字节解释为业务对象，原始 HEX 会继续保留。Operator/broadcast/raw state 和 channel buffers 尚未完整解码，分页不意味着支持任意状态格式。

样本中的 `ttlTimestamp` 是快照实际存储的 TTL 最近访问时间，单位为毫秒；无 TTL 包装时为空。工具展示该时间戳和可解码值，不自动过滤记录，也不推断是否过期：原作业的 TTL 时长、更新策略和状态可见性配置不在快照中。MapState 的 TTL 时间戳对应具体 Map entry。

算子名称和 UID 的显示取决于快照保存的信息。Flink 1.20 `_metadata` 不包含这两个字段，无法从 operator hash 逆推出名称或原始 UID；较新格式（如 Flink 2.2）实际保存这两个字段、且运行时 API 可读取时，界面会显示它们。添加作业 JAR 用于恢复状态类型，工具不会运行作业 main 或猜测 UID。默认项目依赖仍为 Flink 1.20.5，这一展示能力不代表正式支持 Flink 2.2 快照解析。

子任务是同一算子的并行实例，没有独立业务名称。“子任务 0/2”表示并行度为 2 的算子中的第 0 个实例，编号从 0 开始；完整 operator hash 仍用于筛选和导出定位。

Flink 1.20 `_metadata` 也不包含业务记录条数、checkpoint 耗时或生成时间。格式版本不等于 Flink 版本。引用状态大小可能重复计算 shared 文件，不代表去重磁盘占用。原始状态每页最多 1000 条；单条 Key/Value 最多解码 1 MiB，超出时标记 RAW，HEX 最多展示 2048 字节并注明截断。支持范围内的已解码文本不会在 4096 字符处截断，筛选可匹配长文本后面的内容。业务查询仍最多返回 10000 个 key，每个 key 的 List/Map 最多显示 1000 项，长文本会明确标记截断。分页大小不限制底层恢复所需的文件大小；大快照需足够的本地临时磁盘。

Java 17+ 的必要模块访问参数已写入 desktop JAR 的 manifest（`java.base/java.util`），直接 `java -jar` 启动即可。若直接用 IDE/classpath 启动包含 Flink 作业的功能，请设置 JVM 参数 `--add-opens=java.base/java.util=ALL-UNNAMED`。

依据：[State Processor API](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/libs/state_processor_api/)、[Checkpoint/Savepoint 支持边界](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/state/checkpoints_vs_savepoints/)、[Savepoints](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/state/savepoints/)。

## 验证

```sh
mvn -B -ntp test
```

自动化测试覆盖真实 metadata roundtrip、canonical 与 Snappy 内容、堆后端 MapState null、窗口命名空间和复合键长度、RocksDB 增量文件和 key-group 范围、连续翻页及切换条件、本地及 S3 URI 映射后的 State Processor API 查询、缺失/截断/大小异常、取消、路径映射，以及源文件的 SHA-256/大小/mtime 保持一致。另已用打包后的 JAR 验证示例快照生成、CLI 导入和桌面导入/原始样本/业务查询。集成测试在本机启动临时 Flink MiniCluster，需要本地回环端口。

顺序翻页基准：在同一台 Apple Silicon 机器上，使用约 81 MiB 的人工 RocksDB 增量快照（8 万条 1 KiB String 值，约四分之一匹配），连续读取 40 页、每页 400 条，共返回 1.6 万条。与 v0.1.0 比较，检查记录数由 1,311,183 降到 64,078，三次测试的中位时间由 3.95 秒降到 0.24 秒；返回顺序和内容的 SHA-256 相同。每次计时均从新会话开始，含首次文件复制。实际耗时取决于本机磁盘及快照大小。

## 本地数据

运行时显示和导出的路径、状态值可能含作业数据。下载的快照、用户 JAR、报告和本地依赖缓存不属于源码；默认忽略 `snapshots/`、`checkpoints/`、`savepoints/`、`reports/`、`target/` 和 `.maven-repo/`，请将本地数据放在这些目录或仓库之外。示例中的名称、URI 和状态值均为人工测试数据。
