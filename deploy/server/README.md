# 浏览器服务器部署

需要 Docker Engine 和 Docker Compose v2。服务使用单个访问令牌，适合受信任团队；在浏览器中输入令牌后配置 MinIO 并导入快照。默认只绑定本机回环地址。

## 下载包启动

完整解压 `flink-debug-tool-server-<版本>.zip`，进入解压目录执行：

```sh
./start.sh
```

脚本在首次启动时生成随机令牌，保存到权限为 `0600` 的 `.env`，并仅在当前终端显示。打开 `http://localhost:8080`，输入该令牌。发布包内包含 `app.jar`，不需要 Java、Maven 或 Node；首次启动会下载 Java 17 容器基础镜像。

## 源码启动

在源码仓库中执行：

```sh
cd deploy/server
./start.sh
```

已有唯一的 `target/*-desktop.jar` 时，脚本直接使用该 JAR。否则源码 Dockerfile 在独立构建阶段通过 Maven 和 Java 17 打包。运行阶段只包含 Java 17 和应用，不要求宿主机安装 Maven。下载包的 Dockerfile 则直接复制随包的 `app.jar`。

## 在浏览器中分析快照

1. 打开启动脚本显示的地址，输入服务器访问令牌，创建分析会话。
2. 若原作业使用自定义 POJO 或类型，先上传原作业 JAR 和必要依赖。缺少类时，部分状态只能显示原始字节。
3. 填写服务器能够访问的 MinIO Endpoint、Access Key、Secret Key 和 Bucket。快照路径填写对象键，例如 `checkpoints/job-001/chk-42` 或 `savepoints/savepoint-001/_metadata`；也可使用同一 Bucket 的 `s3://` URI。MinIO 通常使用 path-style 访问。
4. 发起导入，等待元数据及引用文件下载、完整性检查完成。增量 checkpoint 的 `shared` 等引用文件也必须位于所选 Bucket，保持原对象路径；仅有 `_metadata` 不够。
5. 选择算子，再选择具体子任务，点击“加载数据”。按状态名、Key、Value、Map key 或 Timer 时间设置条件后重新应用；使用上一页、下一页继续浏览。
6. 查看每行的解码状态和诊断。`RAW` / `PARTIAL` 表示原始或部分解码，不能据此推断完整业务数据；只有 `hasMore=false` 且 `complete=true`，才表示当前子任务和当前条件下的支持范围已遍历完。TTL 显示保存的访问时间，不判断记录是否过期。结束后删除分析会话。

通常不需要填写 `originalPrefix`（原快照目录 URI）：同一 Bucket 的 S3 引用会自动对应到对象键。若复制来的 savepoint 仍引用旧目录，可填写原 `_metadata` 所在目录的 URI。例如，新位置是 `snapshots` Bucket 的 `imports/savepoint-001/_metadata`，原引用为 `file:/old/savepoint-001/state.bin`，填写 `file:/old/savepoint-001` 后，工具会读取同一 Bucket 中的 `imports/savepoint-001/state.bin`。

该选项是一个目录前缀映射，不会连接旧文件系统，也不会按文件名猜测文件。当前一次导入只使用一个 Bucket；多个来源、不同前缀或跨 Bucket 的引用需要先整理成可明确映射的单一来源。

## 配置和数据

`.env.example` 列出可选限制。默认端口为 `8080`，最多 4 个会话、30 分钟过期。整个工作目录默认合计最多使用 4 GiB，包含上传的 JAR、下载文件和私有 RocksDB 缓存；每次快照下载最多 5000 个文件，单个 JAR 最多 200 MiB，每个会话最多 16 个 JAR。应用限额不等于 Docker 卷的硬磁盘配额，应为卷设置足够空间和宿主机配额。

工作目录位于 `/data` 命名卷，同一目录只能由一个服务进程使用。分析会话用于临时排查，不是持久分析数据库。服务重启会清理上次未关闭会话及异常退出遗留的数据，需要重新导入快照。

需要其他机器访问时，将 `.env` 中的 `HOST_BIND` 改为服务器地址或 `0.0.0.0`，并通过 HTTPS 反向代理和网络访问控制部署。令牌和 MinIO 凭据只应交给受信任成员。容器默认使用 UID/GID `10001`、只读根文件系统、2 GiB 内存限制，并移除 Linux capabilities。

容器内 `localhost` 指向容器本身。MinIO 在宿主机运行时，可使用 `http://host.docker.internal:<端口>`；MinIO 在其他容器中时，请将两者连接到同一 Docker 网络并使用服务名。MinIO 账号只需具备目标快照及引用文件的读取权限。

```sh
docker compose logs --tail 100 server
docker compose down           # 停止，保留卷；分析会话不持久保存
```

`docker compose down -v` 会删除本部署的数据卷。不要将 `.env`、实际快照、用户 JAR 或导出报告提交到仓库或附到公开问题中。

`GET /api/health` 返回服务就绪状态，其余 API 需要 Bearer token。服务模式由 `--server --bind 0.0.0.0 --port 8080 --work-dir /data` 启动，桌面模式与服务器发布独立。
