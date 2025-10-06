# IM Platform (MVP)

## 目标
最小可运行的 Netty 长连接即时通讯后端：支持认证、单聊文本消息、ACK（服务端接收确认）、离线暂存（内存）、序列号回填。

## 当前模块
- im-common：公共依赖（预留）
- im-protocol：Protobuf 协议定义（`im.proto`）
- im-gateway：Netty 接入 + 消息转发（MVP：内存路由 + 离线暂存）
- im-message-service：预留（后续持久化、未读统计）
- im-client-demo：命令行测试客户端

## 构建
```powershell
mvn clean install -DskipTests
```

## 启动顺序
1. 启动网关（任选其一方式）：
```powershell
# 方式A：进入子模块再运行（推荐，避免父工程没有 mainClass 的报错）
cd im-gateway
mvn spring-boot:run

# 方式B：在根目录指定模块（需让父工程跳过运行，已默认 skip）
cd ..  # 如果之前进入过子目录
mvn -pl im-gateway -am -Dspring-boot.run.skip=false spring-boot:run

# 方式C：直接运行打包后的 JAR（先执行一次构建）
mvn -pl im-gateway -am package -DskipTests
java -jar im-gateway/target/im-gateway-0.0.1-SNAPSHOT.jar
```
2. 启动两个客户端窗口：
```powershell
# 方式1：通过位置参数
mvn -q -pl im-client-demo exec:java -Dexec.args="u1"
mvn -q -pl im-client-demo exec:java -Dexec.args="u2"

# 方式2：通过 system property（未传参数时读取 -DuserId）
mvn -q -pl im-client-demo exec:java -DuserId=u1
mvn -q -pl im-client-demo exec:java -DuserId=u2

# 方式3：进入模块再执行
cd im-client-demo
mvn -q exec:java -Dexec.args="u1"
```
3. 在客户端1 输入：
```
u2:hello
```
客户端2 将收到 TEXT，客户端1 控制台会看到 ACK。

输入 `quit` 退出。

## 消息格式 (简化)
Envelope{ type, msg_id, conversation_id, sequence, oneof body }

## 待办路线（下一步）
- 引入 Redis 替换内存：在线状态 / 序列 / 离线队列
- 增加消息持久化（MySQL or Mongo）
- 增加未读计数、历史拉取
- 支持群聊与写/读扩散策略
- 引入 WebSocket 支持（浏览器/Electron）
- 加入 Kafka 解耦异步扩展
- 监控指标 & 压测脚本

## 协议扩展计划
- 错误码、重试策略、心跳超时机制
- 媒体消息 (image/file) 元数据
- 安全：签名校验、防止伪造 userId

## 注意
当前为裸 TCP + 长度帧；生产需：魔数/版本/压缩标志、流控、异常处理、内存防护。
