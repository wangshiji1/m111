# 分布式日志溯源系统

基于 Go 语言实现的分布式日志溯源系统，包含三大独立模块：日志采集 Sidecar、日志聚合服务、日志存储查询服务。

## 架构设计

```
┌─────────────────┐     gRPC      ┌──────────────────┐     HTTP     ┌─────────────────────┐
│  业务应用       │ ─────────────> │  日志聚合服务    │ ───────────> │  日志存储查询服务   │
│  + Sidecar      │    流式传输    │  (Collector)     │   批量写入   │  (Storage + REST)  │
└─────────────────┘                └──────────────────┘              └─────────┬───────────┘
          │                                                                     │
          │ 写入文件                                                           │ 查询
          ▼                                                                     ▼
    ┌───────────┐                                                         ┌────────────┐
    │ 日志文件  │                                                         │ ClickHouse │
    └───────────┘                                                         └────────────┘
```

## 模块说明

### 1. 日志采集 Sidecar (`sidecar/`)
- **功能**: 实时监控业务应用的日志文件，解析日志内容，通过 gRPC 流式传输到日志聚合服务
- **特性**:
  - 支持 JSON 格式和文本格式日志解析
  - 自动提取 trace_id、span_id、日志级别等字段
  - 支持多文件监控和通配符匹配
  - 批量发送 + 定时刷新机制
  - 自动发现新创建的日志文件

### 2. 日志聚合服务 (`collector/`)
- **功能**: 作为 gRPC 服务端接收来自 Sidecar 的日志，批量转发到存储服务
- **特性**:
  - gRPC 流式接收日志
  - 内存批量聚合
  - 定时刷新到存储服务
  - 高并发支持

### 3. 日志存储查询服务 (`storage/`)
- **功能**: 提供 REST API 接口，负责日志的持久化存储和查询
- **特性**:
  - ClickHouse 高性能存储
  - 数据库连接池管理（防止连接泄漏）
  - RESTful API 接口
  - 支持 TraceID 全链路查询
  - 支持多维度条件查询
  - CORS 跨域支持

## API 接口

### 健康检查
```
GET /api/v1/health
```

### 获取指标
```
GET /api/v1/metrics
```

### 批量写入日志（内部使用）
```
POST /api/v1/logs/batch
Content-Type: application/json

[
  {
    "trace_id": "xxx",
    "span_id": "xxx",
    "service_name": "xxx",
    "level": "INFO",
    "message": "xxx",
    "timestamp": 1234567890
  }
]
```

### 根据 TraceID 查询全链路日志
```
GET /api/v1/logs/trace/{trace_id}?limit=1000
```

### 多条件查询日志
```
GET /api/v1/logs?service_name=xxx&level=INFO&start_time=2024-01-01T00:00:00Z&end_time=2024-01-02T00:00:00Z&limit=100
```

## 快速开始

### 1. 启动 ClickHouse
```bash
docker-compose up -d
```

### 2. 安装依赖
```bash
make deps
```

### 3. 编译所有模块
```bash
make build
```

### 4. 启动服务（按顺序）

**终端1 - 启动存储服务**:
```bash
make run-storage
```

**终端2 - 启动聚合服务**:
```bash
make run-collector
```

**终端3 - 启动示例业务应用（生成日志）**:
```bash
make run-example
```

**终端4 - 启动 Sidecar 采集日志**:
```bash
make run-sidecar
```

### 5. 查询日志

获取某个 TraceID 的全链路日志：
```bash
curl "http://localhost:8080/api/v1/logs/trace/your-trace-id"
```

查询所有 INFO 级别的日志：
```bash
curl "http://localhost:8080/api/v1/logs?level=INFO&limit=10"
```

## 配置说明

配置文件位于 `configs/config.yaml`:

```yaml
sidecar:
  log_paths:                    # 要监控的日志文件路径，支持通配符
    - "./logs/app.log"
    - "./logs/*.log"
  collector_addr: "localhost:50051"  # 聚合服务地址
  service_name: "business-service"   # 服务名称
  batch_size: 100               # 批量发送大小
  flush_interval: 1             # 刷新间隔（秒）

collector:
  grpc_port: 50051              # gRPC 端口
  storage_addr: "localhost:8080" # 存储服务地址
  batch_size: 500
  flush_interval: 1

storage:
  clickhouse:
    addr: "localhost:9000"
    database: "log_db"
    username: "default"
    password: ""
  rest_port: 8080               # REST API 端口
  max_query_rows: 10000         # 最大查询行数
```

## 日志格式

### 支持的 JSON 日志格式
```json
{
  "trace_id": "uuid-string",
  "span_id": "span-id",
  "service": "service-name",
  "level": "INFO",
  "message": "log message",
  "file": "main.go",
  "line": 42,
  "custom_field": "value"
}
```

### 支持的文本日志格式
Sidecar 会自动从文本中提取 `trace_id`、`span_id` 和日志级别：
```
2024-01-01 12:00:00 INFO trace_id=abc-123 span_id=def-456 User login successful
```

## 项目结构

```
.
├── sidecar/            # 日志采集 Sidecar
│   ├── main.go
│   ├── tailer.go       # 文件监控和日志解析
│   └── sender.go       # gRPC 客户端发送
├── collector/          # 日志聚合服务
│   ├── main.go
│   └── server.go       # gRPC 服务端
├── storage/            # 日志存储查询服务
│   ├── main.go
│   ├── clickhouse.go   # ClickHouse 存储层
│   └── handler.go      # REST API 处理器
├── proto/              # gRPC 协议定义
│   ├── log.proto
│   ├── log.pb.go
│   └── log_grpc.pb.go
├── pkg/                # 公共包
│   ├── config/         # 配置加载
│   └── model/          # 数据模型
├── example/            # 示例业务应用
├── configs/            # 配置文件
├── docker-compose.yml  # ClickHouse 容器配置
└── Makefile            # 构建脚本
```

## 关键特性

1. **TraceID 全链路追踪**: 支持通过 TraceID 查询完整的调用链日志
2. **高性能**: 基于 ClickHouse 的列式存储，支持海量日志存储和快速查询
3. **流式传输**: gRPC 流式传输减少网络开销
4. **批量处理**: 多层批量机制提升写入性能
5. **低侵入**: Sidecar 模式无需修改业务代码
6. **高可用**: 各模块独立部署，支持水平扩展

## 高并发优化

### 1. gRPC Resource Exhausted 问题修复

#### Sidecar 客户端优化
- **断路器模式 (Circuit Breaker)**: 当连续失败达到阈值时，自动熔断，避免雪崩效应
- **指数退避重试**: 失败时采用指数退避 + 随机抖动策略，避免重试风暴
- **资源耗尽错误处理**: 针对 `ResourceExhausted` 错误采取更长的退避时间
- **消息大小控制**: 自动估算消息大小，分块发送，避免超出 gRPC 4MB 限制
- **Keepalive 保活**: 配置 gRPC Keepalive 参数，保持长连接稳定
- **流量窗口控制**: 配置初始窗口大小和连接窗口大小，优化流量控制
- **死信队列 (DLQ)**: 发送失败的消息进入死信队列，后台定时重试
- **连接状态监控**: 自动检测连接状态，断开时自动重连

#### Collector 服务端优化
- **并发流限制**: 配置 `MaxConcurrentStreams`，限制最大并发连接数
- **令牌桶限流**: 实现速率限制器，平滑处理突发流量
- **活跃流计数**: 实时监控活跃连接数，超出限制时返回 `ResourceExhausted`
- **HTTP 连接池**: 配置 HTTP 客户端连接池，复用连接减少开销
- **gRPC 工作池**: 配置 `NumStreamWorkers`，优化流处理性能
- **连接生命周期管理**: 配置最大空闲时间和最大存活时间，防止连接老化

### 2. ClickHouse 连接池泄漏修复

#### 连接池管理
- **`database/sql` 标准连接池**: 使用 Go 标准库连接池，替代原生单连接
- **连接数配置**: `MaxOpenConns` (50) + `MaxIdleConns` (10)，平衡并发和资源
- **连接生命周期**: `ConnMaxLifetime` (3600s) + `ConnMaxIdleTime` (600s)，定期回收连接
- **超时控制**: 配置 DialTimeout、ReadTimeout、WriteTimeout，防止连接挂起
- **上下文取消**: 所有数据库操作使用带超时的 Context，确保资源及时释放

#### 资源释放优化
- **`rows.Err()` 检查**: 迭代结束后显式检查 `rows.Err()`，捕获潜在错误
- **`defer rows.Close()`**: 确保查询结果集正确关闭
- **`batch.Abort()`**: 批量插入失败时调用 Abort，释放资源
- **`sync.Once` 关闭**: 使用 `sync.Once` 确保 Close 方法只执行一次
- **连接健康检查**: 后台定时 Ping 检测，自动重连失效连接

### 3. 监控与可观测性

#### 指标采集
所有模块都内置了详细的运行指标：

**Sidecar 指标**:
- 发送成功/失败数
- 重试次数
- 丢弃/溢出数
- 断路器状态

**Collector 指标**:
- 接收/处理/失败数
- 活跃/总连接流数
- 丢弃数

**Storage 指标**:
- 插入/查询成功/失败数
- 活跃/空闲连接数
- 连接等待时间

#### 健康检查
```bash
# 检查存储服务健康状态
curl http://localhost:8080/api/v1/health

# 获取存储服务运行指标
curl http://localhost:8080/api/v1/metrics
```

#### 配置调优参数

```yaml
sidecar:
  max_message_size: 4194304      # 单条消息最大字节
  max_retries: 3                 # 最大重试次数
  initial_backoff_ms: 100        # 初始退避时间
  max_backoff_ms: 5000           # 最大退避时间
  keepalive_time_sec: 60         # Keepalive 间隔
  keepalive_timeout_sec: 20      # Keepalive 超时
  channel_buffer_size: 10000     # 通道缓冲大小

collector:
  max_concurrent_streams: 100    # 最大并发流数
  max_message_size: 16777216     # 最大消息大小
  initial_window_size: 1048576   # 初始窗口大小
  http_client_pool_size: 20      # HTTP 连接池大小

storage:
  clickhouse:
    max_open_conns: 50           # 最大打开连接数
    max_idle_conns: 10           # 最大空闲连接数
    conn_max_lifetime_sec: 3600  # 连接最大生命周期
    conn_max_idle_time_sec: 600  # 连接最大空闲时间
```

### 4. 优雅关闭

所有模块都实现了优雅关闭：
- 接收退出信号后，停止接收新请求
- 等待正在处理的请求完成
- 关闭数据库连接池
- 输出最终运行指标
- 超时时间 30 秒，确保资源释放

## 日志智能脱敏

### 功能说明

系统内置了可配置的日志智能脱敏模块，能够自动识别并屏蔽以下敏感数据：

| 规则名称 | 描述 | 默认状态 |
|---------|------|---------|
| `phone_number` | 中国大陆手机号（13x-19x 开头） | ✅ 启用 |
| `id_card` | 18位身份证号码 | ✅ 启用 |
| `email` | 电子邮箱地址 | ✅ 启用 |
| `bank_card` | 16-19位银行卡号 | ✅ 启用 |
| `password` | 密码字段（password=xxx） | ✅ 启用 |
| `secret_key` | 密钥、API Key、Token 等 | ✅ 启用 |
| `ipv4_address` | IPv4 地址 | ❌ 禁用 |

### 脱敏策略

**默认脱敏方式**（保留前后缀）：
```
手机号: 13812345678 → 138****5678
身份证: 110101199001011234 → 110***********1234
邮箱: test@example.com → tes***********com
```

**固定替换方式**（用于密钥类）：
```
password=mysecret123 → password=***
api_key=abc123xyz → api_key=***
```

### 配置说明

```yaml
sidecar:
  data_masking:
    enabled: true                    # 是否启用脱敏
    mask_character: "*"              # 脱敏字符
    preserve_prefix: 3               # 保留前缀长度
    preserve_suffix: 4               # 保留后缀长度
    rules:
      - name: "phone_number"
        enabled: true
        pattern: '(1[3-9]\d{9})'     # 正则表达式
        replacement: ""              # 空则使用前缀+掩码+后缀方式
      - name: "password"
        enabled: true
        pattern: '(password["\s:=]+["'\'']?)([^"'\''\s,&]+)(["'\'']?)'
        replacement: "$1***$3"       # 正则分组替换
```

### 添加自定义脱敏规则

在配置文件中添加新规则：

```yaml
sidecar:
  data_masking:
    rules:
      - name: "custom_field"
        enabled: true
        pattern: '(custom_field=)(\w+)'
        replacement: "$1***"
```

### 脱敏指标监控

Sidecar 每 30 秒输出脱敏统计：
```
[Masker Metrics] Processed: 15420, Masked: 328
  - phone_number: 156
  - id_card: 42
  - email: 89
  - password: 41
```

也可通过日志查看脱敏处理记录。

## 慢查询监控与告警

### 功能说明

当接口响应时间超过设定阈值（默认 2 秒）时，系统会自动推送告警信息到指定的 Webhook 地址。

### 告警推送格式

```json
{
  "timestamp": "2024-01-15T10:30:45Z",
  "duration_ms": 3520,
  "endpoint": "/api/v1/logs/trace/:trace_id",
  "method": "GET",
  "query_params": "limit=1000",
  "trace_id": "abc-123-def-456",
  "error": "",
  "alert_id": "slow-query-1705314645123456789"
}
```

### 告警抑制机制

为防止告警风暴，系统内置了多重保护：

1. **冷却时间**：连续告警之间至少间隔 60 秒
2. **频率限制**：每分钟最多发送 10 条告警
3. **超时告警**：Webhook 调用超时 5 秒自动放弃

### 配置说明

```yaml
storage:
  slow_query:
    enabled: true                    # 是否启用慢查询监控
    threshold_ms: 2000               # 慢查询阈值（毫秒）
    webhook_url: "http://localhost:9000/alerts"  # 告警接收地址
    webhook_timeout_ms: 5000         # Webhook 调用超时
    cooldown_sec: 60                 # 告警冷却时间
    max_alerts_per_minute: 10        # 每分钟最大告警数
    include_query_details: true      # 是否包含查询详情
```

### 指标监控

通过 `/api/v1/metrics` 查看慢查询统计：

```bash
curl http://localhost:8080/api/v1/metrics
```

响应示例：
```json
{
  "success": true,
  "data": {
    "insert_count": 15420,
    "query_count": 3420,
    "slow_query": {
      "total_queries": 3420,
      "slow_queries": 23,
      "alerts_sent": 12,
      "alerts_dropped": 11,
      "threshold_ms": 2000,
      "enabled": true,
      "last_alert_time": "2024-01-15T10:28:15Z"
    }
  }
}
```

### Webhook 接收示例

使用 Python Flask 接收告警：

```python
from flask import Flask, request

app = Flask(__name__)

@app.route('/alerts', methods=['POST'])
def handle_alert():
    alert = request.json
    print(f"[SLOW QUERY ALERT] {alert['endpoint']} took {alert['duration_ms']}ms")
    return {"status": "ok"}

if __name__ == '__main__':
    app.run(port=9000)
```

## 新文件结构

新增的核心模块：

```
pkg/
├── masker/
│   └── masker.go          # 日志智能脱敏模块
└── slowquery/
    └── monitor.go         # 慢查询监控与告警模块
```

**关键特性总结**：
1. ✅ 7 种预置脱敏规则，支持自定义扩展
2. ✅ 可配置脱敏策略（保留前后缀 / 正则替换）
3. ✅ 脱敏处理统计与监控
4. ✅ 慢查询阈值可配置（默认 2 秒）
5. ✅ Webhook 告警推送
6. ✅ 多重告警抑制机制（冷却 + 频率限制）
7. ✅ 完整的指标监控与输出
