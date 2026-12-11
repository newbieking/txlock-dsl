package io.txlock.core

import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

/**
 * 单把锁的申请参数。
 *
 * @property key 锁唯一标识，不可为空白。
 * @property waitTime 获取锁的最大等待时间；[Duration.ZERO] 表示立即尝试不等待。
 * @property leaseTime 锁租约时长；[Duration.ZERO] 表示交由底层实现自动续期（如看门狗）或无自动过期。
 */
data class LockSpec(
    val key: String,
    val waitTime: Duration = 3.seconds,
    val leaseTime: Duration = Duration.ZERO
) {
    init {
        require(key.isNotBlank()) { "Lock key must not be blank" }
        require(!waitTime.isNegative()) { "waitTime must not be negative: $waitTime" }
        require(!leaseTime.isNegative()) { "leaseTime must not be negative: $leaseTime" }
    }
}

/**
 * 已获取的锁句柄。
 * 实现方必须保证 [close] 幂等，且在锁已过期或重复释放时不抛出非预期致命异常。
 */
interface LockHandle : AutoCloseable {
    val keys: List<String>
    override fun close()
}

/**
 * `tryLock` 的显式返回结果，迫使调用方处理未抢到锁的分支。
 */
sealed interface LockOutcome<out T> {
    data class Acquired<T>(val value: T) : LockOutcome<T>
    data object NotAcquired : LockOutcome<Nothing>

    fun getOrNull(): T? = when (this) {
        is Acquired -> value
        NotAcquired -> null
    }
}

/**
 * 锁底层桥接 SPI。
 * 不同框架（JDK ReentrantLock / Redisson / Lock4j / Curator）只需实现此接口。
 */
interface LockProvider {
    /**
     * 尝试获取单把锁；抢锁超时/竞争失败返回 null；底层通信故障抛异常。
     */
    fun tryAcquire(spec: LockSpec): LockHandle?

    /**
     * 尝试获取多把锁。
     * 默认实现：按 key 去重并字典序排序后依次加锁，任一失败则逆序释放已持有的锁，从源头避免 AB-BA 死锁。
     * 若底层原生支持 MultiLock，可重写此方法。
     */
    fun tryAcquireAll(specs: List<LockSpec>): LockHandle? {
        require(specs.isNotEmpty()) { "Lock specs must not be empty" }
        val ordered = specs
            .associateBy { it.key }
            .values
            .sortedBy { it.key }

        if (ordered.size == 1) {
            return tryAcquire(ordered.first())
        }

        val acquired = ArrayList<LockHandle>(ordered.size)
        try {
            for (spec in ordered) {
                val handle = tryAcquire(spec)
                if (handle == null) {
                    releaseReverse(acquired, primaryError = null)
                    return null
                }
                acquired.add(handle)
            }
        } catch (t: Throwable) {
            releaseReverse(acquired, primaryError = t)
            throw t
        }

        val allKeys = ordered.map { it.key }
        return object : LockHandle {
            override val keys: List<String> = allKeys
            private var closed = false
            override fun close() {
                if (closed) return
                closed = true
                releaseReverse(acquired, primaryError = null)
            }
        }
    }

    private fun releaseReverse(handles: List<LockHandle>, primaryError: Throwable?) {
        var firstError = primaryError
        for (i in handles.indices.reversed()) {
            try {
                handles[i].close()
            } catch (closeErr: Throwable) {
                if (firstError == null) {
                    firstError = closeErr
                } else {
                    firstError.addSuppressed(closeErr)
                }
            }
        }
        if (primaryError == null && firstError != null) {
            throw firstError
        }
    }
}
