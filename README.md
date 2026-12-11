# TxLock

纯 Kotlin 无框架的锁与事务编排 DSL：把易错的并发/事务规则收口在上层编排核心，底层锁与事务实现通过极薄 SPI 桥接自由替换。

## 模块结构

- `txlock-core`：零第三方依赖（仅 `kotlin-stdlib`），包含 `@TxLockDsl` 分层作用域、护栏校验、生命周期编排与 SPI 契约。
- `txlock-testing`：无框架内存替身（`InMemoryLockProvider`、`InMemoryTransactionProvider`、`ExecutionRecorder`）。
- `txlock-bridges/`：按需引入的底层框架桥接模块
  - `txlock-bridge-jdk`：基于 JDK `ReentrantLock` 的单机锁桥接（引用计数清理空闲 key）。
  - `txlock-bridge-jdbc`：零框架依赖的原生 JDBC 事务桥接。
  - `txlock-bridge-spring-tx`：基于 Spring `PlatformTransactionManager` 与 `TransactionSynchronizationManager` 的事务桥接。
  - `txlock-bridge-redisson`：基于纯 Redisson 的分布式锁桥接（支持 Watchdog 自动续期、多锁 `MultiLock` 排序、过期锁释放幂等兜底）。
- `txlock-samples/`：不同框架与部署模式下的使用示例
  - `txlock-sample-ktor`：Ktor 3 + H2 + `txlock-bridge-jdbc` + `txlock-bridge-jdk`，演示协程路由中通过 `withContext(Dispatchers.IO)` 安全编排阻塞锁与事务。
  - `txlock-sample-springboot`：Spring Boot 3 + H2 + `txlock-bridge-spring-tx` + `txlock-bridge-jdk`，演示 Bean 装配、多锁转账防死锁、事务回滚以及外层 `@Transactional` 防呆拦截。
  - `txlock-sample-distributed`：3 个独立 `RedissonClient` 实例模拟多节点并发（热点库存扣减、跨实例 `tryLock`、双向互转防死锁），并附带单机锁跨实例超卖对照组。

## 使用示例

```kotlin
val orderId = txLock.lock(key = "order:create:${cmd.userId}") {
    // 临界区内、事务外前置校验
    validateRateLimit(cmd.userId)

    tx {
        val id = orderRepo.insert(cmd)
        inventoryRepo.deduct(cmd.skuId, cmd.count)

        // 事务已提交、锁尚未释放：安全清理缓存
        afterCommit { cache.evict("stock:${cmd.skuId}") }

        // 事务已提交且锁已释放：发送 MQ，不拖长持锁时间
        afterCommitAndUnlock { eventPublisher.publish(OrderCreated(id)) }

        id
    }
}
```

## 运行全部测试

```bash
mvn test
```

分布式 Redisson 集成测试支持三层自动探测：
1. 环境变量 `TXLOCK_REDIS_URL`（例如 `redis://127.0.0.1:6379`）；
2. 本机运行中的 `127.0.0.1:6379` Redis；
3. 已启动的 Docker 引擎（Testcontainers 自动拉起 `redis:7-alpine`）。

无 Redis 且无 Docker 时，分布式集成测试自动优雅跳过，不影响离线构建。
