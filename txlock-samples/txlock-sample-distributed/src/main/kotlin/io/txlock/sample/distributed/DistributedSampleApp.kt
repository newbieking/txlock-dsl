package io.txlock.sample.distributed

import io.txlock.bridge.jdbc.JdbcTransactionProvider
import io.txlock.bridge.redisson.RedissonLockProvider
import io.txlock.core.LockOutcome
import io.txlock.core.LockProvider
import io.txlock.core.TxLock
import org.h2.jdbcx.JdbcDataSource
import org.redisson.Redisson
import org.redisson.api.RedissonClient
import org.redisson.config.Config
import javax.sql.DataSource
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

/**
 * 模拟一个独立部署的服务实例节点。
 * 每个节点持有独立的 [LockProvider]（例如独立的 [RedissonClient]）与 [TxLock]，共享底层数据库。
 */
class ServiceNode(
    val nodeId: String,
    lockProvider: LockProvider,
    private val txProvider: JdbcTransactionProvider
) {
    val txLock = TxLock(lockProvider = lockProvider, txProvider = txProvider)

    /**
     * 热点库存扣减：先读后写，模拟经典非原子扣减逻辑，依赖外层分布式锁串行化。
     * 可选 [artificialDelayMs] 用于放大临界区窗口，便于对照组复现单机锁跨实例超卖。
     */
    fun deductStock(sku: String, qty: Int, artificialDelayMs: Long = 0, waitTime: Duration = 10.seconds): Boolean {
        return txLock.lock(key = "dist:stock:$sku", waitTime = waitTime) {
            tx {
                val conn = txProvider.currentConnection()
                val current = conn.prepareStatement("SELECT stock FROM dist_inventory WHERE sku = ?").use { ps ->
                    ps.setString(1, sku)
                    ps.executeQuery().use { rs -> if (rs.next()) rs.getInt(1) else error("SKU not found: $sku") }
                }
                if (current < qty) {
                    return@tx false
                }
                if (artificialDelayMs > 0) {
                    Thread.sleep(artificialDelayMs)
                }
                conn.prepareStatement("UPDATE dist_inventory SET stock = ? WHERE sku = ?").use { ps ->
                    ps.setInt(1, current - qty)
                    ps.setString(2, sku)
                    ps.executeUpdate()
                }
                true
            }
        }
    }

    /**
     * 跨实例双账户转账：通过多锁（Redisson MultiLock）自动按 key 字典序加锁，避免死锁。
     */
    fun transfer(fromId: String, toId: String, amount: Long, waitTime: Duration = 10.seconds) {
        txLock.lock(keys = listOf("dist:acct:$fromId", "dist:acct:$toId"), waitTime = waitTime) {
            tx {
                val conn = txProvider.currentConnection()
                val fromBal = conn.prepareStatement("SELECT balance FROM dist_accounts WHERE id = ?").use { ps ->
                    ps.setString(1, fromId)
                    ps.executeQuery().use { rs -> if (rs.next()) rs.getLong(1) else error("Account not found: $fromId") }
                }
                require(fromBal >= amount) { "Insufficient balance on $fromId" }

                conn.prepareStatement("UPDATE dist_accounts SET balance = balance - ? WHERE id = ?").use { ps ->
                    ps.setLong(1, amount)
                    ps.setString(2, fromId)
                    ps.executeUpdate()
                }
                conn.prepareStatement("UPDATE dist_accounts SET balance = balance + ? WHERE id = ?").use { ps ->
                    ps.setLong(1, amount)
                    ps.setString(2, toId)
                    ps.executeUpdate()
                }
            }
        }
    }

    fun <T> tryExecuteExclusive(key: String, waitTime: Duration, block: () -> T): LockOutcome<T> {
        return txLock.tryLock(key = key, waitTime = waitTime) { block() }
    }
}

object DistributedSchema {
    fun createSharedH2(name: String): DataSource = JdbcDataSource().apply {
        setURL("jdbc:h2:mem:$name;DB_CLOSE_DELAY=-1")
        user = "sa"
        password = ""
    }

    fun init(dataSource: DataSource) {
        dataSource.connection.use { conn ->
            conn.createStatement().use { stmt ->
                stmt.execute(
                    """
                    CREATE TABLE IF NOT EXISTS dist_inventory (
                        sku VARCHAR(64) PRIMARY KEY,
                        stock INT NOT NULL
                    )
                    """.trimIndent()
                )
                stmt.execute(
                    """
                    CREATE TABLE IF NOT EXISTS dist_accounts (
                        id VARCHAR(64) PRIMARY KEY,
                        balance BIGINT NOT NULL
                    )
                    """.trimIndent()
                )
            }
        }
    }

    fun resetStock(dataSource: DataSource, sku: String, stock: Int) {
        dataSource.connection.use { conn ->
            conn.prepareStatement("MERGE INTO dist_inventory (sku, stock) KEY (sku) VALUES (?, ?)").use { ps ->
                ps.setString(1, sku)
                ps.setInt(2, stock)
                ps.executeUpdate()
            }
        }
    }

    fun getStock(dataSource: DataSource, sku: String): Int = dataSource.connection.use { conn ->
        conn.prepareStatement("SELECT stock FROM dist_inventory WHERE sku = ?").use { ps ->
            ps.setString(1, sku)
            ps.executeQuery().use { rs -> if (rs.next()) rs.getInt(1) else error("SKU not found: $sku") }
        }
    }

    fun resetAccount(dataSource: DataSource, id: String, balance: Long) {
        dataSource.connection.use { conn ->
            conn.prepareStatement("MERGE INTO dist_accounts (id, balance) KEY (id) VALUES (?, ?)").use { ps ->
                ps.setString(1, id)
                ps.setLong(2, balance)
                ps.executeUpdate()
            }
        }
    }

    fun getBalance(dataSource: DataSource, id: String): Long = dataSource.connection.use { conn ->
        conn.prepareStatement("SELECT balance FROM dist_accounts WHERE id = ?").use { ps ->
            ps.setString(1, id)
            ps.executeQuery().use { rs -> if (rs.next()) rs.getLong(1) else error("Account not found: $id") }
        }
    }
}

fun createRedissonClient(redisUrl: String): RedissonClient {
    val config = Config()
    config.useSingleServer().apply {
        address = redisUrl
        connectionMinimumIdleSize = 2
        connectionPoolSize = 8
    }
    return Redisson.create(config)
}

fun createRedissonNode(nodeId: String, redissonClient: RedissonClient, dataSource: DataSource): ServiceNode {
    return ServiceNode(
        nodeId = nodeId,
        lockProvider = RedissonLockProvider(redissonClient),
        txProvider = JdbcTransactionProvider(dataSource)
    )
}
