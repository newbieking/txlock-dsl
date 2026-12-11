package io.txlock.bridge.redisson

import io.txlock.core.LockSpec
import org.junit.jupiter.api.Test
import org.redisson.api.RLock
import org.redisson.api.RedissonClient
import java.lang.reflect.Proxy
import java.util.concurrent.TimeUnit
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

class RedissonLockProviderUnitTest {

    private data class TryLockCall(val waitTime: Long, val leaseTime: Long, val unit: TimeUnit)

    private fun fakeLock(
        name: String,
        acquireResult: Boolean = true,
        heldByCurrentThread: Boolean = true,
        unlockThrows: Throwable? = null,
        onTryLock: (TryLockCall) -> Unit = {},
        onUnlock: () -> Unit = {}
    ): RLock = Proxy.newProxyInstance(
        RLock::class.java.classLoader,
        arrayOf(RLock::class.java)
    ) { _, method, args ->
        when (method.name) {
            "getName" -> name
            "tryLock" -> {
                if (args != null && args.size == 3) {
                    onTryLock(TryLockCall(args[0] as Long, args[1] as Long, args[2] as TimeUnit))
                }
                acquireResult
            }
            "isHeldByCurrentThread" -> heldByCurrentThread
            "unlock" -> {
                if (unlockThrows != null) throw unlockThrows
                onUnlock()
                Unit
            }
            "toString" -> "FakeRLock($name)"
            else -> error("Unexpected RLock method: ${method.name}")
        }
    } as RLock

    private fun fakeClient(
        lockFactory: (String) -> RLock,
        multiLockFactory: (Array<RLock>) -> RLock = { error("Unexpected getMultiLock") }
    ): RedissonClient = Proxy.newProxyInstance(
        RedissonClient::class.java.classLoader,
        arrayOf(RedissonClient::class.java)
    ) { _, method, args ->
        when (method.name) {
            "getLock" -> lockFactory(args!![0] as String)
            "getMultiLock" -> {
                @Suppress("UNCHECKED_CAST")
                multiLockFactory(args!![0] as Array<RLock>)
            }
            else -> error("Unexpected RedissonClient method: ${method.name}")
        }
    } as RedissonClient

    @Test
    fun `leaseTime ZERO maps to -1L for watchdog renewal and applies keyPrefix`() {
        var requestedKey: String? = null
        var recordedCall: TryLockCall? = null
        var unlockedCount = 0

        val client = fakeClient(lockFactory = { key ->
            requestedKey = key
            fakeLock(
                name = key,
                onTryLock = { recordedCall = it },
                onUnlock = { unlockedCount++ }
            )
        })
        val provider = RedissonLockProvider(client, keyPrefix = "app:lock:")

        val handle = provider.tryAcquire(LockSpec(key = "order:1", waitTime = 500.milliseconds, leaseTime = Duration.ZERO))
        assertNotNull(handle)
        assertEquals("app:lock:order:1", requestedKey)
        assertEquals(TryLockCall(500L, -1L, TimeUnit.MILLISECONDS), recordedCall)

        // 幂等释放：重复 close 仅调用一次 unlock
        handle.close()
        handle.close()
        assertEquals(1, unlockedCount)
    }

    @Test
    fun `positive leaseTime disables watchdog and failed acquisition returns null`() {
        var recordedCall: TryLockCall? = null
        val client = fakeClient(lockFactory = { key ->
            fakeLock(name = key, acquireResult = false, onTryLock = { recordedCall = it })
        })
        val provider = RedissonLockProvider(client)

        val handle = provider.tryAcquire(LockSpec(key = "order:2", waitTime = 2.seconds, leaseTime = 10.seconds))
        assertNull(handle)
        assertEquals(TryLockCall(2000L, 10000L, TimeUnit.MILLISECONDS), recordedCall)
    }

    @Test
    fun `uniform multi-lock sorts keys lexicographically and delegates to getMultiLock`() {
        val multiLockNames = mutableListOf<String>()
        val client = fakeClient(
            lockFactory = { key -> fakeLock(name = key) },
            multiLockFactory = { locks ->
                multiLockNames.addAll(locks.map { it.name })
                fakeLock(name = "multi")
            }
        )
        val provider = RedissonLockProvider(client, keyPrefix = "p:")

        val handle = provider.tryAcquireAll(
            listOf(
                LockSpec("acct:B", waitTime = 1.seconds),
                LockSpec("acct:A", waitTime = 1.seconds),
                LockSpec("acct:B", waitTime = 1.seconds)
            )
        )
        assertNotNull(handle)
        assertEquals(listOf("acct:A", "acct:B"), handle.keys)
        assertEquals(listOf("p:acct:A", "p:acct:B"), multiLockNames)
        handle.close()
    }

    @Test
    fun `expired lock IllegalMonitorStateException during close is swallowed and reported`() {
        val warnings = mutableListOf<String>()
        val client = fakeClient(lockFactory = { key ->
            fakeLock(name = key, unlockThrows = IllegalMonitorStateException("lock expired"))
        })
        val provider = RedissonLockProvider(client) { keys, err ->
            warnings.add("${keys.joinToString(",")}:${err.message}")
        }

        val handle = provider.tryAcquire(LockSpec("slow:task"))
        assertNotNull(handle)
        handle.close()
        assertTrue(warnings == listOf("slow:task:lock expired"))
    }
}
