package io.txlock.bridge.spring

import io.txlock.core.TransactionProvider
import io.txlock.core.TxPropagation
import io.txlock.core.TxSession
import io.txlock.core.TxSpec
import org.springframework.transaction.PlatformTransactionManager
import org.springframework.transaction.TransactionDefinition
import org.springframework.transaction.TransactionStatus
import org.springframework.transaction.support.TransactionSynchronization
import org.springframework.transaction.support.TransactionSynchronizationManager
import org.springframework.transaction.support.TransactionTemplate

/**
 * Spring 事务桥接。
 * 通过 [TransactionSynchronizationManager.isActualTransactionActive] 感知外部 `@Transactional` 事务，
 * 并将 `afterCommit` / `afterRollback` 委托给 Spring 原生事务同步器。
 */
class SpringTransactionProvider(
    private val transactionManager: PlatformTransactionManager
) : TransactionProvider {

    override fun isActive(): Boolean =
        TransactionSynchronizationManager.isActualTransactionActive()

    override fun <T> execute(spec: TxSpec, block: (TxSession) -> T): T {
        val template = TransactionTemplate(transactionManager).apply {
            propagationBehavior = when (spec.propagation) {
                TxPropagation.REQUIRED -> TransactionDefinition.PROPAGATION_REQUIRED
                TxPropagation.REQUIRES_NEW -> TransactionDefinition.PROPAGATION_REQUIRES_NEW
            }
            isReadOnly = spec.readOnly
            spec.timeout?.let { timeout = it.inWholeSeconds.toInt().coerceAtLeast(1) }
        }

        // 使用容器包装，兼容 T 为可空类型（例如 Unit / null）的情况
        var resultBox: Any? = null
        template.executeWithoutResult { status ->
            val session = SpringTxSession(status)
            resultBox = block(session)
        }
        @Suppress("UNCHECKED_CAST")
        return resultBox as T
    }

    private class SpringTxSession(
        private val status: TransactionStatus
    ) : TxSession {
        override fun markRollbackOnly() {
            status.setRollbackOnly()
        }

        override fun registerAfterCommit(action: () -> Unit) {
            TransactionSynchronizationManager.registerSynchronization(object : TransactionSynchronization {
                override fun afterCommit() {
                    action()
                }
            })
        }

        override fun registerAfterRollback(action: () -> Unit) {
            TransactionSynchronizationManager.registerSynchronization(object : TransactionSynchronization {
                override fun afterCompletion(status: Int) {
                    if (status == TransactionSynchronization.STATUS_ROLLED_BACK) {
                        action()
                    }
                }
            })
        }
    }
}
