package io.txlock.bridge.jdk

import io.txlock.core.LockHandle
import io.txlock.core.LockProvider
import io.txlock.core.LockSpec
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.TimeUnit
import java.util.concurrent.locks.ReentrantLock

/**
 * 基于 JDK [ReentrantLock] 的单机锁桥接实现（无外部依赖）。
 * 通过引用计数自动清理空闲 key，避免长期运行下 [ConcurrentHashMap] 内存泄漏。
 */
class JdkReentrantLockProvider(
    private val fair: Boolean = false
) : LockProvider {

    private class LockEntry(fair: Boolean) {
        val lock = ReentrantLock(fair)
        var refCount = 0
    }

    private val entries = ConcurrentHashMap<String, LockEntry>()

    /** 当前活跃（正在持有或等待中）的锁 key 数量，可用于监控或测试断言。 */
    val activeKeyCount: Int get() = entries.size

    override fun tryAcquire(spec: LockSpec): LockHandle? {
        val entry = entries.compute(spec.key) { _, existing ->
            (existing ?: LockEntry(fair)).also { it.refCount++ }
        }!!

        val acquired = try {
            if (spec.waitTime.isPositive()) {
                entry.lock.tryLock(spec.waitTime.inWholeNanoseconds, TimeUnit.NANOSECONDS)
            } else {
                entry.lock.tryLock()
            }
        } catch (interrupted: InterruptedException) {
            Thread.currentThread().interrupt()
            decrementAndCleanup(spec.key, entry)
            return null
        } catch (t: Throwable) {
            decrementAndCleanup(spec.key, entry)
            throw t
        }

        if (!acquired) {
            decrementAndCleanup(spec.key, entry)
            return null
        }

        return object : LockHandle {
            override val keys: List<String> = listOf(spec.key)
            private var closed = false

            override fun close() {
                if (closed) return
                closed = true
                try {
                    if (entry.lock.isHeldByCurrentThread) {
                        entry.lock.unlock()
                    }
                } finally {
                    decrementAndCleanup(spec.key, entry)
                }
            }
        }
    }

    private fun decrementAndCleanup(key: String, target: LockEntry) {
        entries.computeIfPresent(key) { _, existing ->
            if (existing !== target) return@computeIfPresent existing
            existing.refCount--
            if (existing.refCount <= 0) null else existing
        }
    }
}
