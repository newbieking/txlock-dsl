package io.txlock.bridge.jdk

import io.txlock.core.LockOutcome
import io.txlock.core.TxLock
import io.txlock.testing.InMemoryTransactionProvider
import org.junit.jupiter.api.Test
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

class JdkReentrantLockProviderTest {

    @Test
    fun `concurrent increments are serialized and idle entries are cleaned up`() {
        val provider = JdkReentrantLockProvider()
        val txLock = TxLock(provider, InMemoryTransactionProvider())
        val threads = 8
        val iterationsPerThread = 200
        val pool = Executors.newFixedThreadPool(threads)
        val ready = CountDownLatch(threads)
        val start = CountDownLatch(1)
        val done = CountDownLatch(threads)
        var counter = 0

        repeat(threads) {
            pool.submit {
                ready.countDown()
                start.await()
                try {
                    repeat(iterationsPerThread) {
                        txLock.lock("counter:shared", waitTime = 5.seconds) {
                            counter++
                        }
                    }
                } finally {
                    done.countDown()
                }
            }
        }

        assertTrue(ready.await(5, TimeUnit.SECONDS))
        start.countDown()
        assertTrue(done.await(15, TimeUnit.SECONDS))
        pool.shutdown()

        assertEquals(threads * iterationsPerThread, counter)
        assertEquals(0, provider.activeKeyCount)
    }

    @Test
    fun `tryLock returns NotAcquired when lock is held by another thread`() {
        val provider = JdkReentrantLockProvider()
        val txLock = TxLock(provider, InMemoryTransactionProvider())
        val held = CountDownLatch(1)
        val release = CountDownLatch(1)
        val pool = Executors.newSingleThreadExecutor()

        val holder = pool.submit {
            txLock.lock("res:busy", waitTime = 1.seconds) {
                held.countDown()
                release.await(5, TimeUnit.SECONDS)
            }
        }

        assertTrue(held.await(5, TimeUnit.SECONDS))
        val outcome = txLock.tryLock("res:busy", waitTime = 50.milliseconds) { "unexpected" }
        assertEquals(LockOutcome.NotAcquired, outcome)

        release.countDown()
        holder.get(5, TimeUnit.SECONDS)
        pool.shutdown()
        assertEquals(0, provider.activeKeyCount)
    }

    @Test
    fun `multi-lock with opposite key orders never deadlocks`() {
        val provider = JdkReentrantLockProvider()
        val txLock = TxLock(provider, InMemoryTransactionProvider())
        val pool = Executors.newFixedThreadPool(2)
        val done = CountDownLatch(2)
        var total = 0

        pool.submit {
            try {
                repeat(100) {
                    txLock.lock(keys = listOf("acct:1", "acct:2"), waitTime = 5.seconds) { total++ }
                }
            } finally {
                done.countDown()
            }
        }
        pool.submit {
            try {
                repeat(100) {
                    txLock.lock(keys = listOf("acct:2", "acct:1"), waitTime = 5.seconds) { total++ }
                }
            } finally {
                done.countDown()
            }
        }

        assertTrue(done.await(10, TimeUnit.SECONDS))
        pool.shutdown()
        assertEquals(200, total)
        assertEquals(0, provider.activeKeyCount)
    }
}
