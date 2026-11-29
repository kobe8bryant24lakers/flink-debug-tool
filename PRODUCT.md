# Product

<!-- impeccable:product-schema 1 -->

## Platform

web

## Stack

用户确认复用现有 Java 解析器，提供无需 Node.js 的浏览器界面。前端使用原生 HTML、CSS、JavaScript，资源随 JAR 分发；服务端使用 JDK HTTP 服务与 MinIO Java SDK。

## Users

需要定位 Flink 问题的开发者和运维人员；服务器版首版用于团队内部，共享访问令牌。

## Product Purpose

像分析 Java dump 一样检查 checkpoint/savepoint 的算子、子任务、状态 Schema 和解码数据，用实际状态证据定位 Flink 作业问题。

## Operating Context

现有桌面版本支持 Windows 和 macOS。浏览器版本在远端服务器运行，接收业务 JAR 和 MinIO 快照位置，在服务器端下载快照引用并解析；使用 Docker Compose 一键启动。

## Capabilities and Constraints

- 主要适配 Flink 1.20 + RocksDB；快照来自已有作业，无需连接生产 Flink 集群。
- 优先支持 String、Map、timer 等常用状态类型，使用原有解析器和条件分页接口；明确展示解码失败和不完整结果。
- 根据 metadata 中的引用获取状态文件，包含增量 checkpoint 的 shared/private 文件。
- 用户已确认首版使用共享访问令牌；业务 JAR 是受信任代码，账号权限和多租户隔离尚未列入首版。
- MinIO 密钥与访问令牌不写入浏览器持久存储，分析会话使用独立临时工作目录。

## Brand Commitments

产品名称 Flink State Lens，仓库名称 flink-debug-tool，MIT License。界面沿用中文工具术语。

## Evidence on Hand

仓库已有 Flink 真实生成的示例快照和解析测试；界面不得把示例数据呈现为用户快照结果。真实作业文件、凭据和个人信息不得提交到公共仓库。

## Product Principles

- 解码结果和完整性应有明确证据。
- 导入、选择子任务、查看 Schema、筛选翻页形成连续工作流。
- 原快照保持只读。
- 一套解析行为服务桌面与服务器版本。
