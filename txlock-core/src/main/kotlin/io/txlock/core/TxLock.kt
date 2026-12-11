package io.txlock.core

import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

/**
 * 锁与事务统一编排入口。
 *
 * 编排契约：
 * 1. 编译期通过 [@TxLockDsl] 禁止 `tx { lock { ... } }`；
 * 2. 运行期在加锁前检查 [TransactionProvider.isActive]，默认拦截活跃事务内的加锁；
 * 3. 多把锁自动按字典序排序加锁，避免死锁；
 * 4. 严格保障“提交 → afterCommit → 释放锁 → afterCommitAndUnlock / afterUnlock”的执行序。
 */
@TxLockDsl
class TxLock(
    private val lockProvider: LockProvider,
    private val txProvider: TransactionProvider,
    private val observer: ExecutionObserver = ExecutionObserver.NoOp,
    private val hookFailurePolicy: HookFailurePolicy = HookFailurePolicy.ISOLATE
) {
    fun <T> lock(
        key: String,
        waitTime: Duration = 3.seconds,
        leaseTime: Duration = Duration.ZERO,
        allowInsideTransaction: Boolean = false,
        block: LockScope.() -> T
    ): T = lock(
        specs = listOf(LockSpec(key = key, waitTime = waitTime, leaseTime = leaseTime)),
        allowInsideTransaction = allowInsideTransaction,
        block = block
    )

    fun <T> lock(
        keys: Collection<String>,
        waitTime: Duration = 3.seconds,
        leaseTime: Duration = Duration.ZERO,
        allowInsideTransaction: Boolean = false,
        block: LockScope.() -> T
    ): T = lock(
        specs = keys.map { LockSpec(key = it, waitTime = waitTime, leaseTime = leaseTime) },
        allowInsideTransaction = allowInsideTransaction,
        block = block
    )

    fun <T> lock(
        specs: List<LockSpec>,
        allowInsideTransaction: Boolean = false,
        block: LockScope.() -> T
    ): T = when (val outcome = tryLock(specs, allowInsideTransaction, block)) {
        is LockOutcome.Acquired -> outcome.value
        LockOutcome.NotAcquired -> throw LockAcquisitionException(specs.map { it.key }.distinct().sorted())
    }

    fun <T> tryLock(
        key: String,
        waitTime: Duration = 3.seconds,
        leaseTime: Duration = Duration.ZERO,
        allowInsideTransaction: Boolean = false,
        block: LockScope.() -> T
    ): LockOutcome<T> = tryLock(
        specs = listOf(LockSpec(key = key, waitTime = waitTime, leaseTime = leaseTime)),
        allowInsideTransaction = allowInsideTransaction,
        block = block
    )

    fun <T> tryLock(
        keys: Collection<String>,
        waitTime: Duration = 3.seconds,
        leaseTime: Duration = Duration.ZERO,
        allowInsideTransaction: Boolean = false,
        block: LockScope.() -> T
    ): LockOutcome<T> = tryLock(
        specs = keys.map { LockSpec(key = it, waitTime = waitTime, leaseTime = leaseTime) },
        allowInsideTransaction = allowInsideTransaction,
        block = block
    )

    fun <T> tryLock(
        specs: List<LockSpec>,
        allowInsideTransaction: Boolean = false,
        block: LockScope.() -> T
    ): LockOutcome<T> {
        require(specs.isNotEmpty()) { "Lock specs must not be empty" }
        val normalizedKeys = specs.map { it.key }.distinct().sorted()

        if (!allowInsideTransaction && txProvider.isActive()) {
            throw UnsafeNestingException(
                "Refusing to acquire lock(s) $normalizedKeys inside an active transaction. " +
                    "Reorder to lock { tx { ... } }, or pass allowInsideTransaction = true explicitly."
            )
        }

        val handle = lockProvider.tryAcquireAll(specs)
        if (handle == null) {
            observer.onLockFailed(normalizedKeys)
            return LockOutcome.NotAcquired
        }

        observer.onLockAcquired(handle.keys)
        val committedUnlockHooks = mutableListOf<() -> Unit>()
        val normalUnlockHooks = mutableListOf<() -> Unit>()
        var primaryFailure: Throwable? = null

        val result = try {
            LockScope(
                lockedKeys = handle.keys,
                txProvider = txProvider,
                committedUnlockHooks = committedUnlockHooks,
                normalUnlockHooks = normalUnlockHooks,
                observer = observer,
                hookFailurePolicy = hookFailurePolicy
            ).block()
        } catch (t: Throwable) {
            primaryFailure = t
            throw t
        } finally {
            try {
                handle.close()
            } catch (closeErr: Throwable) {
                if (primaryFailure != null) {
                    primaryFailure.addSuppressed(closeErr)
                } else {
                    primaryFailure = closeErr
                    throw closeErr
                }
            } finally {
                observer.onLockReleased(handle.keys)
            }
            if (committedUnlockHooks.isNotEmpty()) {
                runGuardedHooks(
                    phase = HookPhase.AFTER_COMMIT_AND_UNLOCK,
                    actions = committedUnlockHooks,
                    observer = observer,
                    policy = hookFailurePolicy,
                    primaryFailure = primaryFailure
                )
            }
        }

        if (normalUnlockHooks.isNotEmpty()) {
            runGuardedHooks(
                phase = HookPhase.AFTER_UNLOCK,
                actions = normalUnlockHooks,
                observer = observer,
                policy = hookFailurePolicy
            )
        }
        return LockOutcome.Acquired(result)
    }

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
            committedUnlockHooks = null,
            observer = observer,
            hookFailurePolicy = hookFailurePolicy,
            block = block
        )
    }
}
