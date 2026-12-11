package io.txlock.sample.ktor

import io.ktor.client.request.get
import io.ktor.client.request.post
import io.ktor.client.statement.bodyAsText
import io.ktor.http.HttpStatusCode
import io.ktor.server.testing.testApplication
import io.txlock.bridge.jdbc.JdbcTransactionProvider
import io.txlock.testing.ExecutionRecorder
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import org.junit.jupiter.api.Test
import java.util.UUID
import kotlin.test.assertEquals
import kotlin.test.assertFalse

class KtorSampleTest {

    @Test
    fun `deduct succeeds with strict hook order and rolls back on failure`() = testApplication {
        val ds = createH2DataSource("ktor_test_${UUID.randomUUID().toString().replace("-", "")}")
        val recorder = ExecutionRecorder()

        application {
            inventoryModule(
                dataSource = ds,
                observer = recorder,
                onCacheEvict = { recorder.record("cache:evict:$it") },
                onEventPublish = { recorder.record("mq:publish:$it") }
            )
        }

        val repo = InventoryRepository(JdbcTransactionProvider(ds))
        repo.initSchema()
        repo.upsertStock("SKU-1", 10)

        // 1. 正常扣减 3 件
        val okRes = client.post("/inventory/SKU-1/deduct?qty=3")
        assertEquals(HttpStatusCode.OK, okRes.status)
        assertEquals("7", okRes.bodyAsText())
        assertEquals(
            listOf(
                "lock:acquired:inventory:SKU-1",
                "tx:started:REQUIRED",
                "cache:evict:inventory:SKU-1",
                "tx:committed:REQUIRED",
                "lock:released:inventory:SKU-1",
                "mq:publish:stock.deducted:SKU-1:7"
            ),
            recorder.events
        )

        // 2. 模拟提交前故障：数据库应回滚为 7，且不触发缓存清理与 MQ 发送
        recorder.clear()
        val failRes = client.post("/inventory/SKU-1/deduct?qty=2&fail=true")
        assertEquals(HttpStatusCode.InternalServerError, failRes.status)
        assertEquals("7", client.get("/inventory/SKU-1").bodyAsText())
        assertFalse(recorder.events.any { it.startsWith("cache:evict") || it.startsWith("mq:publish") })
    }

    @Test
    fun `concurrent deduct requests never oversell`() = testApplication {
        val ds = createH2DataSource("ktor_conc_${UUID.randomUUID().toString().replace("-", "")}")

        application {
            inventoryModule(dataSource = ds)
        }

        val repo = InventoryRepository(JdbcTransactionProvider(ds))
        repo.initSchema()
        repo.upsertStock("SKU-HOT", 20)

        // 30 个并发请求各扣减 1 件，预期恰好 20 个成功、10 个 409 Conflict、最终库存 0
        val statuses = coroutineScope {
            (1..30).map {
                async { client.post("/inventory/SKU-HOT/deduct?qty=1").status }
            }.awaitAll()
        }

        assertEquals(20, statuses.count { it == HttpStatusCode.OK })
        assertEquals(10, statuses.count { it == HttpStatusCode.Conflict })
        assertEquals("0", client.get("/inventory/SKU-HOT").bodyAsText())
    }
}
