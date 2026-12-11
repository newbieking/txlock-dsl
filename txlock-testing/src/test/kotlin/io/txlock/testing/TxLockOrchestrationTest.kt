package io.txlock.testing

import io.txlock.core.*
import org.junit.jupiter.api.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class TxLockOrchestrationTest {

    @Test
    fun `normal lock and tx executes hooks in strict lifecycle order`() {
        val lockProvider = InMemoryLockProvider()
        val txProvider = InMemoryTransactionProvider()
        val recorder = ExecutionRecorder()
        val txLock = TxLock(lockProvider, txProvider, recorder)

        val orderId = txLock.lock("order:100") {
            recorder.record("biz:pre-check")
            afterUnlock { recorder.record("hook:afterUnlock") }
            tx {
                recorder.record("biz:db-write")
                afterCommit { recorder.record("hook:afterCommit") }
                afterCommitAndUnlock { recorder.record("hook:afterCommitAndUnlock") }
                afterRollback { recorder.record("hook:afterRollback") }
                42L
            }
        }

        assertEquals(42L, orderId)
        assertFalse(lockProvider.isHeld("order:100"))
        assertEquals(
            listOf(
                "lock:acquired:order:100",
                "biz:pre-check",
                "tx:started:REQUIRED",
                "biz:db-write",
                "hook:afterCommit",
                "tx:committed:REQUIRED",
                "lock:released:order:100",
                "hook:afterCommitAndUnlock",
                "hook:afterUnlock"
            ),
            recorder.events
        )
    }

    @Test
    fun `rollback skips afterCommit and afterCommitAndUnlock while firing afterRollback`() {
        val lockProvider = InMemoryLockProvider()
        val txProvider = InMemoryTransactionProvider()
        val recorder = ExecutionRecorder()
        val txLock = TxLock(lockProvider, txProvider, recorder)

        assertFailsWith<IllegalStateException> {
            txLock.lock("stock:1") {
                afterUnlock { recorder.record("hook:afterUnlock") }
                tx {
                    afterCommit { recorder.record("hook:afterCommit") }
                    afterCommitAndUnlock { recorder.record("hook:afterCommitAndUnlock") }
                    afterRollback { recorder.record("hook:afterRollback") }
                    throw IllegalStateException("insufficient stock")
                }
            }
        }

        assertFalse(lockProvider.isHeld("stock:1"))
        assertEquals(
            listOf(
                "lock:acquired:stock:1",
                "tx:started:REQUIRED",
                "hook:afterRollback",
                "tx:rolledBack:REQUIRED",
                "lock:released:stock:1"
            ),
            recorder.events
        )
    }

    @Test
    fun `markRollbackOnly rolls back even without throwing exception`() {
        val lockProvider = InMemoryLockProvider()
        val txProvider = InMemoryTransactionProvider()
        val recorder = ExecutionRecorder()
        val txLock = TxLock(lockProvider, txProvider, recorder)

        val result = txLock.lock("order:200") {
            tx {
                afterCommit { recorder.record("hook:afterCommit") }
                afterCommitAndUnlock { recorder.record("hook:afterCommitAndUnlock") }
                afterRollback { recorder.record("hook:afterRollback") }
                markRollbackOnly()
                "aborted"
            }
        }

        assertEquals("aborted", result)
        assertTrue("hook:afterRollback" in recorder.events)
        assertFalse("hook:afterCommit" in recorder.events)
        assertFalse("hook:afterCommitAndUnlock" in recorder.events)
    }

    @Test
    fun `refuses to acquire lock inside active transaction by default`() {
        val lockProvider = InMemoryLockProvider()
        val txProvider = InMemoryTransactionProvider()
        val txLock = TxLock(lockProvider, txProvider)

        txProvider.withExternalTransaction {
            assertFailsWith<UnsafeNestingException> {
                txLock.lock("account:1") { "should fail" }
            }
            assertFalse(lockProvider.isHeld("account:1"))

            val allowed = txLock.lock("account:1", allowInsideTransaction = true) { "explicit escape" }
            assertEquals("explicit escape", allowed)
        }
    }

    @Test
    fun `multi-lock deduplicates sorts lexicographically and rolls back partial acquisition`() {
        val lockProvider = InMemoryLockProvider()
        val txProvider = InMemoryTransactionProvider()
        val txLock = TxLock(lockProvider, txProvider)

        txLock.lock(keys = listOf("k:c", "k:a", "k:b", "k:a")) {
            assertEquals(listOf("k:a", "k:b", "k:c"), lockedKeys)
        }
        assertEquals(listOf("k:a", "k:b", "k:c"), lockProvider.acquiredOrder)
        assertEquals(listOf("k:c", "k:b", "k:a"), lockProvider.releasedOrder)

        // 预占 k:b 后申请 [k:c, k:a, k:b]，应自动释放已拿到的 k:a
        lockProvider.holdKey("k:b")
        val outcome = txLock.tryLock(keys = listOf("k:c", "k:a", "k:b")) { "never" }
        assertEquals(LockOutcome.NotAcquired, outcome)
        assertFalse(lockProvider.isHeld("k:a"))
        assertTrue(lockProvider.isHeld("k:b"))
    }

    @Test
    fun `lock throws LockAcquisitionException while tryLock returns NotAcquired`() {
        val lockProvider = InMemoryLockProvider().apply { holdKey("job:daily") }
        val txLock = TxLock(lockProvider, InMemoryTransactionProvider())

        assertEquals(LockOutcome.NotAcquired, txLock.tryLock("job:daily") { 1 })
        val err = assertFailsWith<LockAcquisitionException> {
            txLock.lock("job:daily") { 1 }
        }
        assertEquals(listOf("job:daily"), err.keys)
    }

    @Test
    fun `hook failure is isolated by default and does not overwrite business result`() {
        val recorder = ExecutionRecorder()
        val txLock = TxLock(
            lockProvider = InMemoryLockProvider(),
            txProvider = InMemoryTransactionProvider(),
            observer = recorder,
            hookFailurePolicy = HookFailurePolicy.ISOLATE
        )

        val result = txLock.lock("notify:1") {
            tx {
                afterCommitAndUnlock { error("mq down") }
                "ok"
            }
        }

        assertEquals("ok", result)
        assertTrue(recorder.events.any { it == "hook:failed:AFTER_COMMIT_AND_UNLOCK:mq down" })
    }
}
