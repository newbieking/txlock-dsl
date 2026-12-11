package io.txlock.sample.distributed

import io.txlock.bridge.jdbc.JdbcTransactionProvider
import io.txlock.bridge.jdk.JdkReentrantLockProvider
import io.txlock.core.LockOutcome
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.Assumptions.assumeTrue
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import org.redisson.api.RedissonClient
import org.testcontainers.DockerClientFactory
import org.testcontainers.containers.GenericContainer
import java.net.InetSocketAddress
import java.net.Socket
import java.util.UUID
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class DistributedConcurrencyTest {

    private var redisContainer: GenericContainer<*>? = null
    private var redisUrl: String? = null

    @BeforeAll
    fun detectRedisEnvironment() {
        val envUrl = System.getenv("TXLOCK_REDIS_URL")?.takeIf { it.isNotBlank() }
        if (envUrl != null) {
            redisUrl = envUrl
            return
        }
        if (isPortOpen("127.0.0.1", 6379)) {
            redisUrl = "redis://127.0.0.1:6379"
            return
        }
        if (isDockerAvailable()) {
            val container = GenericContainer("redis:7-alpine").withExposedPorts(6379)
            container.start()
            redisContainer = container
            redisUrl = "redis://${container.host}:${container.getMappedPort(6379)}"
        }
    }

    @AfterAll
    fun tearDown() {
        redisContainer?.stop()
    }

    private fun isPortOpen(host: String, port: Int): Boolean = try {
        Socket().use { it.connect(InetSocketAddress(host, port), 300) }
        true
    } catch (_: Throwable) {
        false
    }

    private fun isDockerAvailable(): Boolean = try {
        DockerClientFactory.instance().isDockerAvailable
    } catch (_: Throwable) {
        false
    }

    /**
     * 离线反例对照组（无需 Redis）：
     * 3 个独立服务实例各自持有单机 `JdkReentrantLockProvider` 访问共享数据库，
     * 并发扣减必然发生超卖（成功扣减次数 > 初始库存），直观证明跨实例必须切换分布式锁桥接。
     */
    @Test
    fun `control group - independent JDK local locks oversell across multiple instances`() {
        val ds = DistributedSchema.createSharedH2("local_fail_${UUID.randomUUID().toString().replace("-", "")}")
        DistributedSchema.init(ds)
        DistributedSchema.resetStock(ds, "SKU-CTRL", 5)

        val nodes = (1..3).map { idx ->
            ServiceNode(
                nodeId = "node-$idx",
                lockProvider = JdkReentrantLockProvider(), // 每个节点独立的单机锁
                txProvider = JdbcTransactionProvider(ds)
            )
        }

        val pool = Executors.newFixedThreadPool(3)
        val ready = CountDownLatch(3)
        val start = CountDownLatch(1)
        val done = CountDownLatch(3)
        val successCount = AtomicInteger(0)

        nodes.forEach { node ->
            pool.submit {
                ready.countDown()
                start.await()
                try {
                    repeat(3) {
                        if (node.deductStock("SKU-CTRL", qty = 1, artificialDelayMs = 40)) {
                            successCount.incrementAndGet()
                        }
                    }
                } finally {
                    done.countDown()
                }
            }
        }

        assertTrue(ready.await(5, TimeUnit.SECONDS))
        start.countDown()
        assertTrue(done.await(10, TimeUnit.SECONDS))
        pool.shutdown()

        // 初始库存 5，3 个节点共发起 9 次扣减；因为各自锁不住其他节点，必然出现超卖或丢更新
        val finalStock = DistributedSchema.getStock(ds, "SKU-CTRL")
        assertTrue(
            successCount.get() > 5 || (5 - successCount.get() != finalStock),
            "Expected consistency violation with per-node local locks, but got success=${successCount.get()}, finalStock=$finalStock"
        )
    }

    @Test
    fun `three independent Redisson instances serialize hot inventory deduction without oversell`() {
        val url = redisUrl
        assumeTrue(url != null, "Skipping Redisson integration test: set TXLOCK_REDIS_URL, run local Redis :6379, or start Docker")

        val ds = DistributedSchema.createSharedH2("redisson_stock_${UUID.randomUUID().toString().replace("-", "")}")
        DistributedSchema.init(ds)
        DistributedSchema.resetStock(ds, "SKU-DIST", 20)

        val clients = (1..3).map { createRedissonClient(url!!) }
        try {
            val nodes = clients.mapIndexed { idx, client -> createRedissonNode("node-${idx + 1}", client, ds) }
            val pool = Executors.newFixedThreadPool(9)
            val done = CountDownLatch(36)
            val successCount = AtomicInteger(0)

            repeat(36) { req ->
                val node = nodes[req % nodes.size]
                pool.submit {
                    try {
                        if (node.deductStock("SKU-DIST", qty = 1, waitTime = 15.seconds)) {
                            successCount.incrementAndGet()
                        }
                    } finally {
                        done.countDown()
                    }
                }
            }

            assertTrue(done.await(30, TimeUnit.SECONDS))
            pool.shutdown()

            assertEquals(20, successCount.get())
            assertEquals(0, DistributedSchema.getStock(ds, "SKU-DIST"))
        } finally {
            clients.forEach(RedissonClient::shutdown)
        }
    }

    @Test
    fun `cross-instance tryLock returns NotAcquired while another instance holds the lock`() {
        val url = redisUrl
        assumeTrue(url != null, "Skipping Redisson integration test: no Redis/Docker available")

        val ds = DistributedSchema.createSharedH2("redisson_try_${UUID.randomUUID().toString().replace("-", "")}")
        val client1 = createRedissonClient(url!!)
        val client2 = createRedissonClient(url)
        val pool = Executors.newSingleThreadExecutor()
        try {
            val node1 = createRedissonNode("node-1", client1, ds)
            val node2 = createRedissonNode("node-2", client2, ds)
            val key = "dist:exclusive:${UUID.randomUUID()}"
            val held = CountDownLatch(1)
            val release = CountDownLatch(1)

            val holder = pool.submit {
                node1.txLock.lock(key, waitTime = 5.seconds) {
                    held.countDown()
                    release.await(10, TimeUnit.SECONDS)
                }
            }

            assertTrue(held.await(5, TimeUnit.SECONDS))
            val outcome = node2.tryExecuteExclusive(key, waitTime = 100.milliseconds) { "unexpected" }
            assertEquals(LockOutcome.NotAcquired, outcome)

            release.countDown()
            holder.get(5, TimeUnit.SECONDS)
        } finally {
            pool.shutdown()
            client1.shutdown()
            client2.shutdown()
        }
    }

    @Test
    fun `three independent Redisson instances bidirectional transfers never deadlock`() {
        val url = redisUrl
        assumeTrue(url != null, "Skipping Redisson integration test: no Redis/Docker available")

        val ds = DistributedSchema.createSharedH2("redisson_xfer_${UUID.randomUUID().toString().replace("-", "")}")
        DistributedSchema.init(ds)
        DistributedSchema.resetAccount(ds, "A", 1000L)
        DistributedSchema.resetAccount(ds, "B", 1000L)

        val clients = (1..3).map { createRedissonClient(url!!) }
        try {
            val nodes = clients.mapIndexed { idx, client -> createRedissonNode("node-${idx + 1}", client, ds) }
            val pool = Executors.newFixedThreadPool(6)
            val done = CountDownLatch(40)

            repeat(20) { i ->
                val nodeA = nodes[i % nodes.size]
                val nodeB = nodes[(i + 1) % nodes.size]
                pool.submit {
                    try {
                        nodeA.transfer("A", "B", 1L, waitTime = 15.seconds)
                    } finally {
                        done.countDown()
                    }
                }
                pool.submit {
                    try {
                        nodeB.transfer("B", "A", 1L, waitTime = 15.seconds)
                    } finally {
                        done.countDown()
                    }
                }
            }

            assertTrue(done.await(30, TimeUnit.SECONDS))
            pool.shutdown()

            assertEquals(1000L, DistributedSchema.getBalance(ds, "A"))
            assertEquals(1000L, DistributedSchema.getBalance(ds, "B"))
        } finally {
            clients.forEach(RedissonClient::shutdown)
        }
    }
}
