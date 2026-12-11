package io.txlock.core

@DslMarker
annotation class TxLockDsl

open class TxLockException(
    message: String,
    cause: Throwable? = null
) : RuntimeException(message, cause)

/**
 * 检测到不安全的嵌套顺序（例如在活跃事务内部尝试获取锁）时抛出。
 */
class UnsafeNestingException(message: String) : TxLockException(message)

/**
 * 在规定等待时间内未能获取到锁时抛出。
 */
class LockAcquisitionException(
    val keys: List<String>,
    message: String = "Failed to acquire lock(s): ${keys.joinToString(", ")}"
) : TxLockException(message)
