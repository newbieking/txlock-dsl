package io.txlock.core

enum class HookPhase {
    AFTER_COMMIT,
    AFTER_ROLLBACK,
    AFTER_COMMIT_AND_UNLOCK,
    AFTER_UNLOCK
}

/**
 * 后置回调抛异常时的处理策略。
 */
enum class HookFailurePolicy {
    /** 隔离回调异常并通知 [ExecutionObserver.onHookFailed]，避免覆盖已提交的主流程返回值。 */
    ISOLATE,

    /** 将回调异常直接向上抛出（多个回调异常会通过 suppressed 附加）。 */
    PROPAGATE
}

/**
 * 零依赖可观测性 SPI，方便上层桥接 SLF4J / Micrometer / OpenTelemetry 或测试断言。
 */
interface ExecutionObserver {
    fun onLockAcquired(keys: List<String>) {}
    fun onLockFailed(keys: List<String>) {}
    fun onLockReleased(keys: List<String>) {}
    fun onTxStarted(spec: TxSpec) {}
    fun onTxCommitted(spec: TxSpec) {}
    fun onTxRolledBack(spec: TxSpec, cause: Throwable?) {}
    fun onHookFailed(phase: HookPhase, error: Throwable) {}

    companion object {
        val NoOp: ExecutionObserver = object : ExecutionObserver {}
    }
}
