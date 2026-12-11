package io.txlock.core

import kotlin.time.Duration

enum class TxPropagation {
    REQUIRED,
    REQUIRES_NEW
}

data class TxSpec(
    val propagation: TxPropagation = TxPropagation.REQUIRED,
    val readOnly: Boolean = false,
    val timeout: Duration? = null
) {
    init {
        if (timeout != null) {
            require(timeout.isPositive()) { "Transaction timeout must be positive: $timeout" }
        }
    }
}

/**
 * 当前活跃事务会话的控制句柄，由底层事务桥接实现提供。
 */
interface TxSession {
    /** 将当前事务标记为仅回滚（即便业务块正常返回，最终也会回滚）。 */
    fun markRollbackOnly()

    /** 注册事务成功提交后的回调。若事务回滚，则不执行。 */
    fun registerAfterCommit(action: () -> Unit)

    /** 注册事务回滚后的回调。若事务提交，则不执行。 */
    fun registerAfterRollback(action: () -> Unit)
}

/**
 * 事务底层桥接 SPI。
 * 不同框架（Spring TransactionTemplate / Exposed / JOOQ / 原生 JDBC）只需实现此接口。
 */
interface TransactionProvider {
    /**
     * 当前执行线程是否存在活跃事务（包含 DSL 外部通过注解或模板开启的事务）。
     */
    fun isActive(): Boolean

    /**
     * 按 [spec] 开启或加入事务，并在事务边界内执行 [block]。
     * [block] 抛出异常或调用 [TxSession.markRollbackOnly] 时必须回滚事务。
     */
    fun <T> execute(spec: TxSpec, block: (TxSession) -> T): T
}
