package io.txlock.sample.ktor

import io.ktor.http.HttpStatusCode
import io.ktor.server.application.Application
import io.ktor.server.engine.embeddedServer
import io.ktor.server.netty.Netty
import io.ktor.server.response.respondText
import io.ktor.server.routing.get
import io.ktor.server.routing.post
import io.ktor.server.routing.routing
import io.txlock.bridge.jdbc.JdbcTransactionProvider
import io.txlock.bridge.jdk.JdkReentrantLockProvider
import io.txlock.core.ExecutionObserver
import io.txlock.core.TxLock
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import org.h2.jdbcx.JdbcDataSource
import javax.sql.DataSource

class InsufficientStockException(sku: String, remain: Int, requested: Int) :
    RuntimeException("Insufficient stock for $sku: remain=$remain, requested=$requested")

class InventoryRepository(
    private val txProvider: JdbcTransactionProvider
) {
    fun initSchema() {
        txProvider.withConnection { conn ->
            conn.createStatement().use { stmt ->
                stmt.execute(
                    """
                    CREATE TABLE IF NOT EXISTS inventory (
                        sku VARCHAR(64) PRIMARY KEY,
                        stock INT NOT NULL
                    )
                    """.trimIndent()
                )
            }
        }
    }

    fun upsertStock(sku: String, stock: Int) {
        txProvider.withConnection { conn ->
            conn.prepareStatement("MERGE INTO inventory (sku, stock) KEY (sku) VALUES (?, ?)").use { ps ->
                ps.setString(1, sku)
                ps.setInt(2, stock)
                ps.executeUpdate()
            }
        }
    }

    fun getStock(sku: String): Int? = txProvider.withConnection { conn ->
        conn.prepareStatement("SELECT stock FROM inventory WHERE sku = ?").use { ps ->
            ps.setString(1, sku)
            ps.executeQuery().use { rs -> if (rs.next()) rs.getInt(1) else null }
        }
    }

    fun updateStock(sku: String, newStock: Int) {
        val conn = txProvider.currentConnection()
        conn.prepareStatement("UPDATE inventory SET stock = ? WHERE sku = ?").use { ps ->
            ps.setInt(1, newStock)
            ps.setString(2, sku)
            ps.executeUpdate()
        }
    }
}

class InventoryService(
    private val txLock: TxLock,
    private val repo: InventoryRepository,
    private val onCacheEvict: (String) -> Unit = {},
    private val onEventPublish: (String) -> Unit = {}
) {
    /**
     * 同步业务编排方法：不依赖 Ktor，也不依赖具体锁/事务框架。
     * 若需要在提交前模拟异常，可传入 [failAfterUpdate] = true 验证回滚。
     */
    fun deductStock(sku: String, qty: Int, failAfterUpdate: Boolean = false): Int {
        require(qty > 0) { "qty must be positive" }
        return txLock.lock(key = "inventory:$sku") {
            tx {
                val current = repo.getStock(sku)
                    ?: throw IllegalArgumentException("SKU not found: $sku")
                if (current < qty) {
                    throw InsufficientStockException(sku, current, qty)
                }
                val remain = current - qty
                repo.updateStock(sku, remain)

                afterCommit { onCacheEvict("inventory:$sku") }
                afterCommitAndUnlock { onEventPublish("stock.deducted:$sku:$remain") }

                if (failAfterUpdate) {
                    error("Simulated downstream failure before commit")
                }
                remain
            }
        }
    }

    fun getStock(sku: String): Int? = repo.getStock(sku)
}

fun createH2DataSource(dbName: String): DataSource = JdbcDataSource().apply {
    setURL("jdbc:h2:mem:$dbName;DB_CLOSE_DELAY=-1")
    user = "sa"
    password = ""
}

fun Application.inventoryModule(
    dataSource: DataSource = createH2DataSource("ktor_demo"),
    observer: ExecutionObserver = ExecutionObserver.NoOp,
    onCacheEvict: (String) -> Unit = {},
    onEventPublish: (String) -> Unit = {}
): InventoryService {
    val txProvider = JdbcTransactionProvider(dataSource)
    val lockProvider = JdkReentrantLockProvider()
    val txLock = TxLock(lockProvider, txProvider, observer)
    val repo = InventoryRepository(txProvider).apply { initSchema() }
    val service = InventoryService(txLock, repo, onCacheEvict, onEventPublish)

    routing {
        get("/inventory/{sku}") {
            val sku = call.parameters["sku"] ?: return@get call.respondText("missing sku", status = HttpStatusCode.BadRequest)
            val stock = withContext(Dispatchers.IO) { service.getStock(sku) }
            if (stock == null) {
                call.respondText("not found", status = HttpStatusCode.NotFound)
            } else {
                call.respondText(stock.toString())
            }
        }

        post("/inventory/{sku}/deduct") {
            val sku = call.parameters["sku"] ?: return@post call.respondText("missing sku", status = HttpStatusCode.BadRequest)
            val qty = call.request.queryParameters["qty"]?.toIntOrNull()
                ?: return@post call.respondText("invalid qty", status = HttpStatusCode.BadRequest)
            val fail = call.request.queryParameters["fail"]?.toBoolean() ?: false

            // 关键点：将阻塞 JDBC + ThreadLocal 事务整体切到 Dispatchers.IO，
            // 既不阻塞 Ktor EventLoop，也确保 lock/tx 全程在单一线程上执行。
            try {
                val remain = withContext(Dispatchers.IO) {
                    service.deductStock(sku, qty, failAfterUpdate = fail)
                }
                call.respondText(remain.toString(), status = HttpStatusCode.OK)
            } catch (e: InsufficientStockException) {
                call.respondText(e.message ?: "insufficient stock", status = HttpStatusCode.Conflict)
            } catch (e: IllegalStateException) {
                call.respondText(e.message ?: "error", status = HttpStatusCode.InternalServerError)
            }
        }
    }
    return service
}

fun main() {
    embeddedServer(Netty, port = 8080) {
        inventoryModule()
    }.start(wait = true)
}
