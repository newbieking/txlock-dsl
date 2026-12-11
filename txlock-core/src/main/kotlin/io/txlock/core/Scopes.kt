package io.txlock.core

import kotlin.time.Duration

/**
 * 事务作用域。
 * 受 [@TxLockDsl] 约束：在 [TxScope] 内无法隐式调用外层 [TxLock.lock]，从编译期阻断“事务包锁”。
 */
@TxLockDsl
class TxScope internal constructor(
    private val session: TxSession,
    private val committedUnlockHooks: MutableList<() -> Unit>?,
    private val observer: ExecutionObserver,
    private val hookFailurePolicy: HookFailurePolicy
) {
    /** 将当前事务标记为回滚，即便代码块正常返回也不提交。 */
    fun markRollbackOnly() {
        session.markRollbackOnly()
    }

    /**
     * 事务成功提交后立即执行（若在外层 `lock` 内，此时**锁尚未释放**）。
     * 适用：强一致缓存失效/刷新、更新需串行化的外部状态。
     */
    fun afterCommit(action: () -> Unit) {
        session.registerAfterCommit {
            runGuardedHook(HookPhase.AFTER_COMMIT, action, observer, hookFailurePolicy)
        }
    }

    /**
     * 事务成功提交**且**外层锁释放后执行（若无外层锁，则等同于 [afterCommit]）。
     * 适用：发送 MQ / 领域事件、触发异步任务、审计通知，避免拖长持锁时间。
     */
    fun afterCommitAndUnlock(action: () -> Unit) {
        if (committedUnlockHooks != null) {
            session.registerAfterCommit {
                committedUnlockHooks.add(action)
            }
        } else {
            afterCommit(action)
        }
    }

    /**
     * 事务回滚后执行。
     */
    fun afterRollback(action: () -> Unit) {
        session.registerAfterRollback {
            runGuardedHook(HookPhase.AFTER_ROLLBACK, action, observer, hookFailurePolicy)
        }
    }
}

/**
 * 锁临界区作用域。
 * 允许在临界区内执行前置校验、通过 [tx] 开启事务，或注册 [afterUnlock] 回调。
 * 默认不暴露嵌套 `lock`，多锁场景应使用顶层 `lock(keys = ...)` 统一排序加锁以防死锁。
 */
@TxLockDsl
class LockScope internal constructor(
    val lockedKeys: List<String>,
    private val txProvider: TransactionProvider,
    private val committedUnlockHooks: MutableList<() -> Unit>,
    private val normalUnlockHooks: MutableList<() -> Unit>,
    private val observer: ExecutionObserver,
    private val hookFailurePolicy: HookFailurePolicy
) {
    fun <T> tx(
        propagation: TxPropagation = TxPropagation.REQUIRED,
        readOnly: Boolean = false,
        timeout: Duration? = null,
        block: TxScope.() -> T
    ): T {
        val spec = TxSpec(propagation = propagation, readOnly = readOnly, timeout = timeout)
        return executeTx(
            txProvider = txProvider,
            spec = spec,
            committedUnlockHooks = committedUnlockHooks,
            observer = observer,
            hookFailurePolicy = hookFailurePolicy,
            block = block
        )
    }

    /**
     * 临界区正常结束且锁释放后执行（不依赖内部是否开启事务）。
     */
    fun afterUnlock(action: () -> Unit) {
        normalUnlockHooks.add(action)
    }
}

internal fun <T> executeTx(
    txProvider: TransactionProvider,
    spec: TxSpec,
    committedUnlockHooks: MutableList<() -> Unit>?,
    observer: ExecutionObserver,
    hookFailurePolicy: HookFailurePolicy,
    block: TxScope.() -> T
): T {
    observer.onTxStarted(spec)
    var committed = false
    var failure: Throwable? = null
    return try {
        txProvider.execute(spec) { session ->
            session.registerAfterCommit { committed = true }
            TxScope(
                session = session,
                committedUnlockHooks = committedUnlockHooks,
                observer = observer,
                hookFailurePolicy = hookFailurePolicy
            ).block()
        }
    } catch (t: Throwable) {
        failure = t
        throw t
    } finally {
        if (committed && failure == null) {
            observer.onTxCommitted(spec)
        } else {
            observer.onTxRolledBack(spec, failure)
        }
    }
}

internal fun runGuardedHook(
    phase: HookPhase,
    action: () -> Unit,
    observer: ExecutionObserver,
    policy: HookFailurePolicy
) {
    try {
        action()
    } catch (t: Throwable) {
        observer.onHookFailed(phase, t)
        if (policy == HookFailurePolicy.PROPAGATE) {
            throw t
        }
    }
}

internal fun runGuardedHooks(
    phase: HookPhase,
    actions: List<() -> Unit>,
    observer: ExecutionObserver,
    policy: HookFailurePolicy,
    primaryFailure: Throwable? = null
) {
    var hookFailure: Throwable? = null
    for (action in actions) {
        try {
            action()
        } catch (t: Throwable) {
            observer.onHookFailed(phase, t)
            if (policy == HookFailurePolicy.PROPAGATE) {
                if (primaryFailure != null) {
                    primaryFailure.addSuppressed(t)
                } else if (hookFailure == null) {
                    hookFailure = t
                } else {
                    hookFailure.addSuppressed(t)
                }
            }
        }
    }
    if (primaryFailure == null && hookFailure != null) {
        throw hookFailure
    }
}
