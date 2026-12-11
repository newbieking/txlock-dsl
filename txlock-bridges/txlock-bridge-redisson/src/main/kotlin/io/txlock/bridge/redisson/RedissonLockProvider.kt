package io.txlock.bridge.redisson

import io.txlock.core.LockHandle
import io.txlock.core.LockProvider
import io.txlock.core.LockSpec
import org.redisson.api.RLock
import org.redisson.api.RedissonClient
import java.util.concurrent.TimeUnit

/**
 * 基于 Redisson 的分布式锁桥接实现（不依赖 Spring，可复用于 Ktor / Spring Boot / 纯 Kotlin 服务）。
 *
 * 特性：
 * - [LockSpec.leaseTime] 为 `Duration.ZERO` 时传入 `-1L`，启用 Redisson Watchdog 自动续期；
 * - 多把锁且参数一致时，自动按 key 字典序排序后使用 Redisson `MultiLock` 整体加锁；
 * - [LockHandle.close] 幂等且对已过期锁的 `IllegalMonitorStateException` 做安全兜底，不覆盖主业务返回值。
 */
class RedissonLockProvider(
    private val redissonClient: RedissonClient,
    private val keyPrefix: String = "txlock:",
    private val onUnlockWarning: (keys: List<String>, error: Throwable) -> Unit = { _, _ -> }
) : LockProvider {

    override fun tryAcquire(spec: LockSpec): LockHandle? {
        val rLock = redissonClient.getLock(prefixedKey(spec.key))
        val acquired = tryLockWithSpec(rLock, spec)
        if (!acquired) return null
        return RedissonLockHandle(
            rLock = rLock,
            keys = listOf(spec.key),
            onUnlockWarning = onUnlockWarning
        )
    }

    override fun tryAcquireAll(specs: List<LockSpec>): LockHandle? {
        require(specs.isNotEmpty()) { "Lock specs must not be empty" }
        val ordered = specs
            .associateBy { it.key }
            .values
            .sortedBy { it.key }

        if (ordered.size == 1) {
            return tryAcquire(ordered.first())
        }

        val first = ordered.first()
        val uniformParams = ordered.all { it.waitTime == first.waitTime && it.leaseTime == first.leaseTime }
        if (!uniformParams) {
            return super.tryAcquireAll(ordered)
        }

        val locks = ordered.map { redissonClient.getLock(prefixedKey(it.key)) }.toTypedArray()
        val multiLock = redissonClient.getMultiLock(*locks)
        val acquired = tryLockWithSpec(multiLock, first)
        if (!acquired) return null

        return RedissonLockHandle(
            rLock = multiLock,
            keys = ordered.map { it.key },
            onUnlockWarning = onUnlockWarning
        )
    }

    private fun prefixedKey(key: String): String = if (keyPrefix.isEmpty()) key else "$keyPrefix$key"

    private fun tryLockWithSpec(lock: RLock, spec: LockSpec): Boolean {
        val waitMs = spec.waitTime.inWholeMilliseconds
        val leaseMs = if (spec.leaseTime.isPositive()) spec.leaseTime.inWholeMilliseconds else -1L
        return try {
            lock.tryLock(waitMs, leaseMs, TimeUnit.MILLISECONDS)
        } catch (_: InterruptedException) {
            Thread.currentThread().interrupt()
            false
        }
    }

    private class RedissonLockHandle(
        private val rLock: RLock,
        override val keys: List<String>,
        private val onUnlockWarning: (List<String>, Throwable) -> Unit
    ) : LockHandle {
        private var closed = false

        override fun close() {
            if (closed) return
            closed = true
            try {
                if (rLock.isHeldByCurrentThread) {
                    rLock.unlock()
                }
            } catch (e: IllegalMonitorStateException) {
                onUnlockWarning(keys, e)
            }
        }
    }
}
