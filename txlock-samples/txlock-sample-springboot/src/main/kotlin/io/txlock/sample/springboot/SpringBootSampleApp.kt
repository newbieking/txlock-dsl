package io.txlock.sample.springboot

import io.txlock.bridge.jdk.JdkReentrantLockProvider
import io.txlock.bridge.spring.SpringTransactionProvider
import io.txlock.core.ExecutionObserver
import io.txlock.core.LockProvider
import io.txlock.core.TransactionProvider
import io.txlock.core.TxLock
import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.runApplication
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.http.HttpStatus
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.stereotype.Service
import org.springframework.transaction.PlatformTransactionManager
import org.springframework.transaction.annotation.Transactional
import org.springframework.web.bind.annotation.*

@SpringBootApplication
class SpringBootSampleApp

fun main(args: Array<String>) {
    runApplication<SpringBootSampleApp>(*args)
}

@Configuration
class TxLockConfiguration {

    @Bean
    fun lockProvider(): LockProvider = JdkReentrantLockProvider()

    @Bean
    fun transactionProvider(txManager: PlatformTransactionManager): TransactionProvider =
        SpringTransactionProvider(txManager)

    @Bean
    fun txLock(
        lockProvider: LockProvider,
        txProvider: TransactionProvider,
        observers: List<ExecutionObserver>
    ): TxLock {
        val composite = if (observers.isEmpty()) {
            ExecutionObserver.NoOp
        } else {
            CompositeExecutionObserver(observers)
        }
        return TxLock(lockProvider = lockProvider, txProvider = txProvider, observer = composite)
    }
}

private class CompositeExecutionObserver(
    private val delegates: List<ExecutionObserver>
) : ExecutionObserver {
    override fun onLockAcquired(keys: List<String>) = delegates.forEach { it.onLockAcquired(keys) }
    override fun onLockFailed(keys: List<String>) = delegates.forEach { it.onLockFailed(keys) }
    override fun onLockReleased(keys: List<String>) = delegates.forEach { it.onLockReleased(keys) }
    override fun onTxStarted(spec: io.txlock.core.TxSpec) = delegates.forEach { it.onTxStarted(spec) }
    override fun onTxCommitted(spec: io.txlock.core.TxSpec) = delegates.forEach { it.onTxCommitted(spec) }
    override fun onTxRolledBack(spec: io.txlock.core.TxSpec, cause: Throwable?) =
        delegates.forEach { it.onTxRolledBack(spec, cause) }
    override fun onHookFailed(phase: io.txlock.core.HookPhase, error: Throwable) =
        delegates.forEach { it.onHookFailed(phase, error) }
}

class InsufficientBalanceException(accountId: String, balance: Long, amount: Long) :
    RuntimeException("Insufficient balance on $accountId: balance=$balance, amount=$amount")

@Service
class AccountService(
    private val txLock: TxLock,
    private val jdbcTemplate: JdbcTemplate
) {
    val sideEffectLog: MutableList<String> = java.util.concurrent.CopyOnWriteArrayList()

    fun initSchema() {
        jdbcTemplate.execute(
            """
            CREATE TABLE IF NOT EXISTS accounts (
                id VARCHAR(64) PRIMARY KEY,
                balance BIGINT NOT NULL
            )
            """.trimIndent()
        )
    }

    fun resetAccount(id: String, balance: Long) {
        jdbcTemplate.update("MERGE INTO accounts (id, balance) KEY (id) VALUES (?, ?)", id, balance)
    }

    fun getBalance(id: String): Long =
        jdbcTemplate.queryForObject("SELECT balance FROM accounts WHERE id = ?", Long::class.java, id)
            ?: error("Account not found: $id")

    /**
     * 双账户转账：使用多锁 `lock(keys = ...)` 自动按字典序加锁防死锁，
     * 并在 Spring 事务内完成借贷更新与提交/解锁后回调编排。
     */
    fun transfer(fromId: String, toId: String, amount: Long, failBeforeCommit: Boolean = false) {
        require(fromId != toId) { "fromId and toId must differ" }
        require(amount > 0) { "amount must be positive" }

        txLock.lock(keys = listOf("account:$fromId", "account:$toId")) {
            tx {
                val fromBalance = getBalance(fromId)
                if (fromBalance < amount) {
                    throw InsufficientBalanceException(fromId, fromBalance, amount)
                }
                jdbcTemplate.update("UPDATE accounts SET balance = balance - ? WHERE id = ?", amount, fromId)
                jdbcTemplate.update("UPDATE accounts SET balance = balance + ? WHERE id = ?", amount, toId)

                afterCommit { sideEffectLog.add("cache:evict:$fromId,$toId") }
                afterCommitAndUnlock { sideEffectLog.add("event:transfer:$fromId->$toId:$amount") }

                if (failBeforeCommit) {
                    error("Simulated failure before commit")
                }
            }
        }
    }

    /**
     * 反面示例：老代码带有 `@Transactional`，内部误调用 `txLock.lock(...)`。
     * SpringTransactionProvider.isActive() 会感知到外层活跃事务，触发 Fail-Fast 拦截。
     */
    @Transactional
    fun legacyTransactionalCallingLock(accountId: String) {
        txLock.lock("account:$accountId") {
            jdbcTemplate.update("UPDATE accounts SET balance = balance + 1 WHERE id = ?", accountId)
        }
    }
}

@RestController
@RequestMapping("/accounts")
class AccountController(
    private val accountService: AccountService
) {
    @GetMapping("/{id}")
    fun balance(@PathVariable id: String): Long = accountService.getBalance(id)

    @PostMapping("/transfer")
    fun transfer(
        @RequestParam from: String,
        @RequestParam to: String,
        @RequestParam amount: Long,
        @RequestParam(defaultValue = "false") fail: Boolean
    ): String {
        accountService.transfer(from, to, amount, failBeforeCommit = fail)
        return "OK"
    }

    @ExceptionHandler(InsufficientBalanceException::class)
    @ResponseStatus(HttpStatus.CONFLICT)
    fun handleInsufficient(e: InsufficientBalanceException): String = e.message ?: "insufficient balance"
}
