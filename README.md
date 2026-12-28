# AI 本地生活系统

基于黑马点评改造的本地生活点评与交易平台，保留原有 Redis 登录、缓存、关注、签到、GEO 和优惠券秒杀业务，并增加了 **Caffeine + Redis 两级缓存**、**Kafka 异步订单队列** 和 **简单的只读 AI 客服**。

## 主要能力

- 用户登录、探店笔记、点赞、关注、Feed 流、签到、附近商户 GEO。
- 商户缓存：Caffeine 本地缓存 + Redis 二级缓存，Guava BloomFilter 防缓存穿透，互斥锁防缓存击穿，随机 TTL 防缓存雪崩。
- 优惠券秒杀：Lua 脚本原子校验库存和一人一单，预扣库存后发送 Kafka 消息，消费者异步落库。
- 简单的 AI 客服：基于 LangChain4j `@AiService`，提供 `/chat` 流式对话；只允许查询店铺、优惠券、当前用户的优惠券订单，不允许 AI 修改业务数据。
- ChatMemory 使用 Redis 持久化，按会话隔离，窗口 20 条消息。

## AI 接口

```text
GET /chat?memoryId=xxx&message=xxx
```

AI 只读工具：

- 店铺查询：按 ID、名称、分类和经纬度查附近店铺。
- 优惠券查询：按店铺查询优惠券/秒杀券。
- 订单查询：只查询当前登录用户的优惠券订单。

AI 只提供查询和咨询，不提供下单、预约、发券、发布内容或修改业务状态的能力。

## 使用教程

1. 后端使用 Maven 构建，Spring Boot 3.5.6，JDK 17。
2. 修改 `AI-life-backend/src/main/resources/application.yml` 中的 MySQL、Redis、Kafka 和模型 API-KEY 配置。
   - Kafka 默认地址是 `localhost:9092`，也可以用环境变量 `KAFKA_BOOTSTRAP_SERVERS` 覆盖。
3. 执行根目录的 `db.sql` 初始化数据库。
4. 启动 MySQL、Redis 和 Kafka。订单 topic 会自动创建，名称是 `hmdp-order-topic`，消费组是 `hmdp-order-consumer-group`。
5. 前端由 nginx 托管，接口代理到后端 `8081`。

## Kafka 订单链路

```text
Lua：校验库存和一人一单，预扣 Redis 库存
        ↓
Java：KafkaTemplate 发送 SeckillOrderMessage
        ↓
Kafka：hmdp-order-topic
        ↓
Kafka 消费者：幂等落库（Redisson 锁 + 数据库查询兜底）
```

如果 Kafka 投递失败，会补偿 Redis 中预扣的库存和下单标记。Kafka 消费是至少一次投递，订单落库依赖数据库幂等校验防止重复订单。

## 目录

- `AI-life-backend`：Spring Boot 后端。
- `AI-life-frontend`：nginx 静态前端。
- `db.sql`：数据库初始化脚本。
