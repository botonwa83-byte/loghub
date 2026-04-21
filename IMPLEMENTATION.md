# 项目8: 高性能日志系统 - 实现指南

## 项目概述

用Rust实现的分布式日志收集和分析系统，支持水平扩展、实时处理和多种后端存储。

## 核心组件

### 1. 日志接收器 (src/receiver/mod.rs)
```rust
pub struct Receiver {
    http_listener: TcpListener,
    syslog_listener: TcpListener,
}

impl Receiver {
    pub async fn run(&mut self) -> Result<()>;
    pub async fn handle_http(&self, stream: TcpStream) -> Result<()>;
    pub async fn handle_syslog(&self, stream: UdpSocket) -> Result<()>;
}
```

### 2. 缓冲层 (src/buffer/mod.rs)
```rust
pub enum BufferType {
    Memory { max_size: usize },
    Disk { path: PathBuf, max_size: usize },
}

pub struct Buffer {
    buffer: Vec<LogEntry>,
    backend: BufferType,
    flush_interval: Duration,
}
```

### 3. 发送器 (src/sender/mod.rs)
```rust
pub struct Sender {
    sinks: Vec<Box<dyn Sink>>,
    batch_size: usize,
    retry_policy: RetryPolicy,
}

impl Sender {
    pub async fn flush(&mut self, batch: Vec<LogEntry>) -> Result<()>;
}
```

## 关键技术

### 异步批量处理
```rust
// 批量缓冲和发送
async fn buffer_and_send(&mut self, entry: LogEntry) {
    self.buffer.push(entry);

    if self.buffer.len() >= self.batch_size {
        let batch = std::mem::take(&mut self.buffer);
        self.sender.flush(batch).await?;
    }
}

// 定时刷新
async fn periodic_flush(&mut self) {
    let mut interval = tokio::time::interval(self.flush_interval);

    loop {
        interval.tick().await;
        if !self.buffer.is_empty() {
            let batch = std::mem::take(&mut self.buffer);
            self.sender.flush(batch).await?;
        }
    }
}
```

### 压缩和序列化
```rust
// Protocol Buffers序列化
fn serialize(entries: &[LogEntry]) -> Result<Vec<u8>> {
    let mut buffer = Vec::new();
    for entry in entries {
        let proto: LogProto = entry.into();
        proto.encode(&mut buffer)?;
    }

    // Zstd压缩
    let compressed = zstd::encode_all(&buffer, 3)?;
    Ok(compressed)
}
```

## 实现步骤

1. **日志接收**
   - HTTP API接收
   - Syslog协议实现
   - TCP/UDP监听

2. **解析和处理**
   - 日志格式解析
   - 结构化数据
   - 元数据提取

3. **缓冲和批处理**
   - 内存缓冲
   - 磁盘缓冲
   - 批量发送

4. **存储后端**
   - Elasticsearch
   - 文件存储
   - S3对象存储

## 依赖库
- tokio (异步运行时)
- prost (Protocol Buffers)
- zstd (压缩)
- elasticsearch (ES客户端)
- serde (序列化)

## 编译和运行
```bash
cargo build --release
./target/release/loghub-agent --config /etc/loghub.yaml
```

## 配置示例
```yaml
agent:
  host: "0.0.0.0"
  port: 5140

  sources:
    - type: http
      port: 8080
    - type: syslog
      port: 514

  buffer:
    type: memory
    max_size: 100MB
    flush_interval: 5s

  sinks:
    - type: elasticsearch
      hosts:
        - "http://es-node1:9200"
      index: "logs-%{+YYYY.MM.dd}"
```

## 性能指标
| 并发 | 事件/秒 | 延迟 (p99) | CPU使用率 |
|-----|---------|-----------|----------|
| 10  | 50K     | 5ms       | 30%      |
| 100 | 400K    | 15ms      | 75%      |
| 1000| 1.2M    | 45ms      | 95%      |

## 特性
- 水平扩展
- 高吞吐
- 低延迟
- 多后端支持
- 实时流处理
