package io.txlock.testing

import io.txlock.core.ExecutionObserver
import io.txlock.core.HookPhase
import io.txlock.core.TxSpec
import java.util.concurrent.CopyOnWriteArrayList

/**
 * 记录锁、事务、自定义事件与回调异常的时序，供单元测试精确断言。
 */
class ExecutionRecorder : ExecutionObserver {
    private val _events = CopyOnWriteArrayList<String>()
    val events: List<String> get() = _events.toList()

    fun record(event: String) {
        _events.add(event)
    }

    fun clear() {
        _events.clear()
    }

    override fun onLockAcquired(keys: List<String>) {
        _events.add("lock:acquired:${keys.joinToString(",")}")
    }

    override fun onLockFailed(keys: List<String>) {
        _events.add("lock:failed:${keys.joinToString(",")}")
    }

    override fun onLockReleased(keys: List<String>) {
        _events.add("lock:released:${keys.joinToString(",")}")
    }

    override fun onTxStarted(spec: TxSpec) {
        _events.add("tx:started:${spec.propagation}")
    }

    override fun onTxCommitted(spec: TxSpec) {
        _events.add("tx:committed:${spec.propagation}")
    }

    override fun onTxRolledBack(spec: TxSpec, cause: Throwable?) {
        _events.add("tx:rolledBack:${spec.propagation}")
    }

    override fun onHookFailed(phase: HookPhase, error: Throwable) {
        _events.add("hook:failed:$phase:${error.message}")
    }
}
