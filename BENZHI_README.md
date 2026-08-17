# 本质评测环境说明

## 项目

- 项目编号：`hwj-macgo-0012`
- 项目名称：规则驱动的事件归档编排服务
- 项目说明：管理本地传感事件、归档批次、规则版本和可重放处理任务的 Go 服务。

## 固定环境

- Go toolchain：`go1.26.5`
- go.mod language version：`go 1.21`
- GOTOOLCHAIN：`local`
- 支持平台：`linux/amd64`、`linux/arm64`
- Docker 基础镜像：`golang:1.26.5-bookworm`
- Docker manifest：`golang@sha256:53eeac89074db483fdf0ab3be1df32bf6e47562263d2d0d6baa7f26acb4957dd`

## 构建

```bash
./build_benzhi_docker.sh hwj-macgo-0012:benzhi-amd64 linux/amd64
./build_benzhi_docker.sh hwj-macgo-0012:benzhi-arm64 linux/arm64
```

## 运行

```bash
docker run --rm -it --network none hwj-macgo-0012:benzhi-amd64 bash
```

## 容器内验证

```bash
go version
go env GOTOOLCHAIN GOPROXY GOMODCACHE GOCACHE
go test ./...
go vet ./...
go build ./...
```

---

# 项目 README 同步内容

# 规则驱动的事件归档编排服务

## 项目简介

本项目是一个单进程、无外部依赖的规则驱动事件归档编排服务。系统接收本地传感事件，按规则版本创建归档批次，支持事件去重、批次状态机、窗口截止、容量配额、任务重试、幂等请求、乐观版本控制、审计记录、恢复和分页过滤查询。

## 功能特性

- 事件接收与去重
- 基于规则版本的归档批次创建
- 批次状态机（六步以上状态链）
- 窗口截止与容量配额控制
- 任务重试与退避
- 幂等请求支持
- 乐观锁版本控制
- 审计记录
- 启动恢复与崩溃恢复
- 分页过滤查询
- HTTP API 与健康检查
- 统一 JSON 错误响应
- context 超时传播
- 优雅关闭

## 技术栈

- Go 1.21
- 标准库 net/http
- 内存持久化（可替换为文件/SQLite）

## 目录结构

```
.
├── domain/           # 领域对象与接口
├── application/      # 应用服务
│   └── service/      # 业务编排服务
├── repository/       # 仓储实现
├── persistence/      # 持久化抽象与内存实现
├── recovery/         # 恢复逻辑
├── scheduler/        # 后台任务调度
├── query/            # 查询服务
├── audit/            # 审计记录
├── web/              # HTTP 处理器
└── main.go           # 程序入口
```

## 运行

```bash
go run . --self-check
# 或启动服务
go run . --addr=:8080
```

## 测试

```bash
go test ./...
go test -race ./...
go vet ./...
go build ./...
```

## API 示例

- `GET /health` - 健康检查
- `POST /events` - 接收事件
- `GET /batches?page=1&size=10&state=Sealed` - 分页查询批次
- `POST /batches/close` - 手动关闭批次
