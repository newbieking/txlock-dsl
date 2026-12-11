package io.txlock.testing

import io.txlock.core.LockHandle
import io.txlock.core.LockProvider
import io.txlock.core.LockSpec
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CopyOnWriteArrayList

/**
 * 轻量内存锁替身。
 * 支持通过 [holdKey] 预先占锁以模拟并发竞争，并记录每次加锁/释放轨迹。
 */
class InMemoryLockProvider : LockProvider {
    private val heldKeys = ConcurrentHashMap.newKeySet<String>()
    private val _acquiredOrder = CopyOnWriteArrayList<String>()
    private val _releasedOrder = CopyOnWriteArrayList<String>()

    val acquiredOrder: List<String> get() = _acquiredOrder.toList()
    val releasedOrder: List<String> get() = _releasedOrder.toList()

    fun isHeld(key: String): Boolean = heldKeys.contains(key)

    fun holdKey(key: String) {
        heldKeys.add(key)
    }

    fun releaseKey(key: String) {
        heldKeys.remove(key)
    }

    override fun tryAcquire(spec: LockSpec): LockHandle? {
        if (!heldKeys.add(spec.key)) {
            return null
        }
        _acquiredOrder.add(spec.key)
        return object : LockHandle {
            override val keys: List<String> = listOf(spec.key)
            private var closed = false
            override fun close() {
                if (closed) return
                closed = true
                heldKeys.remove(spec.key)
                _releasedOrder.add(spec.key)
            }
        }
    }
}
