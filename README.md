# spring-outbox

用一张 PostgreSQL 表替代 `@Async`，让异步任务在重启、发版、机器故障之后继续执行。

核心只有三件事：

- **入队和业务写在同一个事务里**，业务回滚任务也不存在；
- **用 `FOR UPDATE SKIP LOCKED` 领取**，多机部署不需要分布式锁；
- **成功即删，失败退避，次数用尽进 `DEAD`**，同一个实体的任务可以按 `entity_type + entity_id` 串行。

对应的设计说明见博客《@Async 为什么会丢任务》。

## 模块

| 模块 | 说明 |
|---|---|
| `outbox-spring-boot-starter` | 要引入的 jar |
| `outbox-demo` | 可运行的 Spring Boot 示例 |

## 快速开始

```bash
docker compose up -d          # 本地 PostgreSQL 16，映射到 55432
mvn clean install             # 构建并安装到本地仓库
java -jar outbox-demo/target/outbox-demo-0.1.0-SNAPSHOT.jar
```

demo 默认跑在 **8082**，数据库在 **55432**，避开本机常见的 8080 / 5432 占用；需要时改 `outbox-demo/src/main/resources/application.yml` 或加 `--server.port=`。

另开一个终端：

```bash
curl -X POST localhost:8082/orders/1/complete
curl localhost:8082/orders
```

日志里会出现 `[demo] order 1 completed, sending notification`，然后 outbox 里对应的行被删除。

## 在已有项目中使用

### 1. 依赖

```xml
<dependency>
    <groupId>io.github.zavier</groupId>
    <artifactId>outbox-spring-boot-starter</artifactId>
    <version>0.1.0-SNAPSHOT</version>
</dependency>
```

starter 只依赖 `spring-boot-starter-jdbc`，不绑定 JPA；PostgreSQL 驱动由使用方提供。

### 2. 建表

生产环境用 Flyway / Liquibase 执行 [`outbox/schema.sql`](outbox-spring-boot-starter/src/main/resources/outbox/schema.sql)。本地或测试可以打开自动建表：

```yaml
outbox:
  initialize-schema: true
```

### 3. 配置

```yaml
outbox:
  batch-size: 10
  poll-interval: 2s
  lease: 2m
  max-attempts: 5
  backoff-base: 30s
  backoff-max: 16m
```

`lease` 必须大于单次处理的 P99 耗时，否则任务会在处理中被误判为过期、被别的机器重领。

### 4. 写一个 handler

```java
@Component
public class OrderCompletedHandler implements OutboxHandler {

    @Override
    public String type() {
        return "ORDER_COMPLETED";
    }

    @Override
    public void handle(JsonNode payload) {
        long orderId = payload.path("orderId").asLong();
        // 调短信 / 推送 / 外部 API。必须幂等：任务可能被投递多次。
    }
}
```

抛 `PermanentFailureException` 直接进 `DEAD`（参数非法、对象已删除）；其他异常按指数退避重试。

同一个 `type` 可以注册多个 handler：按 Spring 注入顺序（`@Order`）依次执行，全部成功才删除；任一失败整条任务重试，抛 `PermanentFailureException` 则整条进 `DEAD`。适合「一件事、几个必须一起完成的步骤」，比如先落审计再发通知。

如果几个副作用彼此独立（发通知 + 加积分），更推荐拆成两个 `type`、两条任务：同一个事务里 `enqueue` 两次即可保证原子，而且它们各自重试、各自进 `DEAD`，一条失败不会拖累另一条。

### 5. 入队

```java
@Transactional
public void completeOrder(long orderId) {
    orderRepo.markCompleted(orderId);
    outbox.enqueue(
        "ORDER_COMPLETED",
        "order:%d:completed".formatted(orderId),   // dedupe key
        Map.of("orderId", orderId));
}
```

必须和业务写在同一个事务里。`enqueue` 用的是同一个 `DataSource`，会自动加入当前事务。

`dedupeKey` 有唯一索引，重复提交返回 `-1` 并且不会产生第二条任务。

### 6. 需要同一实体有序时

```java
outbox.enqueue(
    "ORDER_STATUS_CHANGED",
    "order:%d:status:%s".formatted(orderId, status),
    Map.of("orderId", orderId),
    "order",                       // entity_type
    String.valueOf(orderId));      // entity_id
```

同一 `entity_type + entity_id` 的任务按插入顺序执行；不传后两个参数就是完全并行。

如果想让「有序模式」显式化，配置 `outbox.require-entity: true`，没填实体类型的任务不会被领取，漏填会立刻暴露。

## 配置项

| 配置 | 默认值 | 说明 |
|---|---|---|
| `outbox.enabled` | `true` | 是否启用 |
| `outbox.table` | `outbox` | 表名，只能是普通标识符 |
| `outbox.batch-size` | `10` | 每次领取上限 |
| `outbox.poll-interval` | `2s` | 轮询间隔 |
| `outbox.lease` | `2m` | 领取后的可见性租约 |
| `outbox.max-attempts` | `5` | 新任务的默认重试上限，写入行上的 `max_attempts` |
| `outbox.backoff-base` | `30s` | 首次重试延迟，之后翻倍 |
| `outbox.backoff-max` | `16m` | 重试延迟上限 |
| `outbox.require-entity` | `false` | 只领取带实体类型的任务 |
| `outbox.initialize-schema` | `false` | 启动时建表，仅 demo/测试 |

## 保证与边界

| 保证 | 说明 |
|---|---|
| 至少一次 | 崩溃、重启、主从切换都会让任务重跑，handler 必须幂等 |
| 实体内有序 | 填了 `entity_type + entity_id` 才成立 |
| 同一 type 多 handler | 进程内扇出，全部成功才删；跨服务扇出不支持 |
| 全局有序 | 不支持；只能单消费者 |
| exactly-once | 不提供；外部副作用靠下游幂等键 |
| 扇出 / 重放 / 多消费组 | 不支持；一行只能被一个消费者删除 |

不要用它做分钟级长任务：租约要很长，崩溃后重投很慢。

## 运维

```sql
-- 积压
SELECT count(*) FROM outbox WHERE status = 'PENDING';
-- 失败
SELECT count(*) FROM outbox WHERE status = 'DEAD';
-- 最老待办
SELECT now() - min(created_at) FROM outbox WHERE status = 'PENDING';
```

代码里也提供了对应的 `countByStatus` 和 `oldestPendingAgeSeconds`。

`DEAD` 需要告警和重放入口：

```java
repository.requeueDead(taskId);   // status -> PENDING, attempts -> 0
```

表在成功路径上是 `DELETE`，规模天然很小；`DEAD` 行需要定期清理或人工处理。

## 构建与发布

```bash
mvn clean install
```

产物：

- `outbox-spring-boot-starter/target/outbox-spring-boot-starter-0.1.0-SNAPSHOT.jar`
- `outbox-demo/target/outbox-demo-0.1.0-SNAPSHOT.jar`

`mvn install` 之后本地项目可以直接引用；要给别人用就 `mvn deploy` 到私服。

## 测试

```bash
mvn test
```

集成测试用 Testcontainers 起 PostgreSQL，需要本机有 Docker。Docker 25+ 需要 `api.version`（已在 pom 里配好默认值 1.44）；引擎更老时用 `-Ddocker.api.version=1.43` 覆盖。

## 实现要点

- `OutboxPoller` 实现 `SmartLifecycle`，在上下文就绪后启动，停机时先停轮询；
- 每个实例一个单线程 poller，多实例靠 `SKIP LOCKED` 互斥；
- 领取、删除、退避、清理各自是独立事务，不把外部调用包进事务；
- `entity_type` / `entity_id` 可空，NULL 时领取条件短路，等价于并行模式；
- 表名做了白名单校验，其余全部走绑定参数。
