package io.txlock.bridge.jdbc

import io.txlock.core.TransactionProvider
import io.txlock.core.TxPropagation
import io.txlock.core.TxSession
import io.txlock.core.TxSpec
import java.sql.Connection
import javax.sql.DataSource

/**
 * 纯 JDBC 事务桥接（零第三方框架依赖，适合 Ktor / 原生 Kotlin 服务直接使用）。
 * 通过 [currentConnection] 暴露当前线程绑定的事务连接，供 Repository 层复用。
 */
class JdbcTransactionProvider(
    private val dataSource: DataSource
) : TransactionProvider {

    private class JdbcTxState(val connection: Connection) : TxSession {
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

    private val txStack = ThreadLocal.withInitial { ArrayDeque<JdbcTxState>() }

    override fun isActive(): Boolean = txStack.get().isNotEmpty()

    /**
     * 获取当前事务绑定的 [Connection]；若不在事务中则抛出明确异常。
     */
    fun currentConnection(): Connection {
        val stack = txStack.get()
        check(stack.isNotEmpty()) { "No active JDBC transaction bound to current thread" }
        return stack.last().connection
    }

    /**
     * 在事务内复用当前连接；若无活跃事务则临时借用并自动关闭连接（适合只读查询）。
     */
    fun <T> withConnection(block: (Connection) -> T): T {
        val stack = txStack.get()
        if (stack.isNotEmpty()) {
            return block(stack.last().connection)
        }
        return dataSource.connection.use(block)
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

        val conn = dataSource.connection
        val originalAutoCommit = conn.autoCommit
        val originalReadOnly = conn.isReadOnly
        val state = JdbcTxState(conn)
        var committed = false

        try {
            conn.autoCommit = false
            if (spec.readOnly) {
                conn.isReadOnly = true
            }
            stack.addLast(state)

            val result = try {
                block(state)
            } catch (t: Throwable) {
                state.markRollbackOnly()
                throw t
            }

            if (state.rollbackOnly) {
                conn.rollback()
            } else {
                conn.commit()
                committed = true
            }
            return result
        } catch (t: Throwable) {
            runCatching { conn.rollback() }.onFailure { t.addSuppressed(it) }
            throw t
        } finally {
            if (stack.isNotEmpty() && stack.last() === state) {
                stack.removeLast()
            }
            runCatching { conn.isReadOnly = originalReadOnly }
            runCatching { conn.autoCommit = originalAutoCommit }
            runCatching { conn.close() }
            if (committed) {
                state.afterCommitCallbacks.forEach { it() }
            } else {
                state.afterRollbackCallbacks.forEach { it() }
            }
        }
    }
}
