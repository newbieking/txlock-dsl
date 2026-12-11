package io.txlock.sample.springboot

import io.txlock.core.ExecutionObserver
import io.txlock.core.UnsafeNestingException
import io.txlock.testing.ExecutionRecorder
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.context.TestConfiguration
import org.springframework.context.annotation.Bean
import org.springframework.test.web.servlet.MockMvc
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post
import org.springframework.test.web.servlet.result.MockMvcResultMatchers.status
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

@SpringBootTest(
    properties = [
        "spring.datasource.url=jdbc:h2:mem:spring_txlock_test;DB_CLOSE_DELAY=-1",
        "spring.datasource.driver-class-name=org.h2.Driver",
        "spring.datasource.username=sa",
        "spring.datasource.password="
    ]
)
@AutoConfigureMockMvc
class SpringBootSampleTest {

    @TestConfiguration
    class RecorderConfig {
        @Bean
        fun executionRecorder(): ExecutionRecorder = ExecutionRecorder()
    }

    @Autowired
    lateinit var accountService: AccountService

    @Autowired
    lateinit var recorder: ExecutionRecorder

    @Autowired
    lateinit var mockMvc: MockMvc

    @BeforeEach
    fun setUp() {
        accountService.initSchema()
        accountService.resetAccount("A", 1000L)
        accountService.resetAccount("B", 1000L)
        accountService.sideEffectLog.clear()
        recorder.clear()
    }

    @Test
    fun `transfer commits with ordered multi-lock and fires hooks after commit and unlock`() {
        // 传入 B -> A，多锁应自动按字典序排序为 [account:A, account:B]
        mockMvc.perform(
            post("/accounts/transfer")
                .param("from", "B")
                .param("to", "A")
                .param("amount", "250")
        ).andExpect(status().isOk)

        assertEquals(1250L, accountService.getBalance("A"))
        assertEquals(750L, accountService.getBalance("B"))
        assertEquals(
            listOf("cache:evict:B,A", "event:transfer:B->A:250"),
            accountService.sideEffectLog
        )
        assertEquals(
            listOf(
                "lock:acquired:account:A,account:B",
                "tx:started:REQUIRED",
                "tx:committed:REQUIRED",
                "lock:released:account:A,account:B"
            ),
            recorder.events
        )
    }

    @Test
    fun `transfer rolls back database and skips side effects on failure`() {
        assertFailsWith<IllegalStateException> {
            accountService.transfer("A", "B", 300L, failBeforeCommit = true)
        }

        assertEquals(1000L, accountService.getBalance("A"))
        assertEquals(1000L, accountService.getBalance("B"))
        assertTrue(accountService.sideEffectLog.isEmpty())
    }

    @Test
    fun `legacy @Transactional method calling txLock lock is blocked fail-fast`() {
        assertFailsWith<UnsafeNestingException> {
            accountService.legacyTransactionalCallingLock("A")
        }
        assertEquals(1000L, accountService.getBalance("A"))
    }

    @Test
    fun `concurrent bidirectional transfers never deadlock and preserve total balance`() {
        val pool = Executors.newFixedThreadPool(4)
        val done = CountDownLatch(4)

        repeat(2) {
            pool.submit {
                try {
                    repeat(50) { accountService.transfer("A", "B", 1L) }
                } finally {
                    done.countDown()
                }
            }
            pool.submit {
                try {
                    repeat(50) { accountService.transfer("B", "A", 1L) }
                } finally {
                    done.countDown()
                }
            }
        }

        assertTrue(done.await(15, TimeUnit.SECONDS))
        pool.shutdown()

        assertEquals(1000L, accountService.getBalance("A"))
        assertEquals(1000L, accountService.getBalance("B"))
    }
}
