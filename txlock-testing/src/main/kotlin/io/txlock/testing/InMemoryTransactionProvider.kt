package io.txlock.testing

import io.txlock.core.TransactionProvider
import io.txlock.core.TxPropagation
import io.txlock.core.TxSession
import io.txlock.core.TxSpec

/**
 * 纯内存事务替身，模拟基于 ThreadLocal 的事务栈。
 * 支持 [TxPropagation.REQUIRED] 加入已有事务、[TxPropagation.REQUIRES_NEW] 挂起外层事务，
 * 以及通过 [withExternalTransaction] 模拟老代码 `@Transactional` 包裹场景。
 */
class InMemoryTransactionProvider : TransactionProvider {
    private class TxState : TxSession {
        var rollbackOnly = false
        val afterCommitCallbacks = mutableListOf<() -> Unit>()
        val afterRollbackCallbacks = mutableListOf<() -> Unit>()

        override fun markRollbackOnly() {
            rollbackOnly = true
        }

        override fun registerAfterCommit(action: () -> Unit) {
            afterCommitCallbacks.add(action)
        }

        override fun registerAfterRollback(action: () -> Unit) {
            afterRollbackCallbacks.add(action)
        }
    }

    private val txStack = ThreadLocal.withInitial { ArrayDeque<TxState>() }

    override fun isActive(): Boolean = txStack.get().isNotEmpty()

    /**
     * 模拟 DSL 外部（例如老代码 `@Transactional`）已经开启活跃事务的场景。
     */
    fun <T> withExternalTransaction(block: () -> T): T {
        val stack = txStack.get()
        stack.addLast(TxState())
        return try {
            block()
        } finally {
            stack.removeLast()
        }
    }

    override fun <T> execute(spec: TxSpec, block: (TxSession) -> T): T {
        val stack = txStack.get()
        val joinExisting = spec.propagation == TxPropagation.REQUIRED && stack.isNotEmpty()
        if (joinExisting) {
            val current = stack.last()
            return try {
                block(current)
            } catch (t: Throwable) {
                current.markRollbackOnly()
                throw t
            }
        }

        val state = TxState()
        stack.addLast(state)
        var failed = false
        val result = try {
            block(state)
        } catch (t: Throwable) {
            failed = true
            state.markRollbackOnly()
            throw t
        } finally {
            stack.removeLast()
            if (failed || state.rollbackOnly) {
                state.afterRollbackCallbacks.forEach { it() }
            } else {
                state.afterCommitCallbacks.forEach { it() }
            }
        }
        return result
    }
}
