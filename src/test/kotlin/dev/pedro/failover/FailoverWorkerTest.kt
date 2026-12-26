package dev.pedro.failover

import dev.pedro.network.Lease
import dev.pedro.network.OutboxStore
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.time.Duration

class FailoverWorkerTest {
    private val other = Lease("fail-0002", "other", 1)
    private val target = Lease("fail-0001", "target", 1)
    private val batch = listOf(other, target)
    private val confirmed = mutableListOf<List<Lease>>()
    private val delegate = object : OutboxStore {
        override fun claim(limit: Int) = batch.take(limit)
        override fun confirm(acknowledged: List<Lease>): List<Duration> {
            confirmed.add(acknowledged)
            return acknowledged.map { Duration.ofMillis(12) }
        }
    }

    @Test
    fun `control passes the entire batch through without recording a gate`() {
        val store = GatedStore(delegate, crash = false) { error("Unexpected gate") }
        assertThat(store.confirm(store.claim(2))).containsExactly(Duration.ofMillis(12), Duration.ofMillis(12))
        assertThat(confirmed).containsExactly(batch)
    }

    @Test
    fun `a claim without an ack and a later attempt cannot trigger the gate`() {
        val store = GatedStore(delegate, crash = true) { error("Unexpected gate") }
        val partial = store.claim(2).filterNot { it == target }
        val retry = listOf(target.copy(attempt = 2))
        store.confirm(partial)
        store.confirm(retry)
        assertThat(confirmed).containsExactly(partial, retry)
    }

    @Test
    fun `the first ack records the target before waiting and timeout leaves the whole batch unconfirmed`() {
        val steps = mutableListOf<String>()
        val store = GatedStore(delegate, crash = true, awaitKill = { steps.add("wait") }) {
            assertThat(it).isEqualTo(target)
            steps.add("record")
        }
        assertThatThrownBy { store.confirm(batch) }
            .isInstanceOf(IllegalStateException::class.java)
            .hasMessageContaining("Timed out")
        assertThat(steps).containsExactly("record", "wait")
        assertThat(confirmed).isEmpty()
    }

    @Test
    fun `a failed gate insert cannot reach the wait or the real confirmation`() {
        val store = GatedStore(delegate, crash = true, awaitKill = { error("Unexpected wait") }) {
            error("Insert failed")
        }
        assertThatThrownBy { store.confirm(batch) }.hasMessage("Insert failed")
        assertThat(confirmed).isEmpty()
    }

    @Test
    fun `interruption propagates without confirming the batch`() {
        val store = GatedStore(delegate, crash = true, awaitKill = { throw InterruptedException() }) {}
        assertThatThrownBy { store.confirm(batch) }.isInstanceOf(InterruptedException::class.java)
        assertThat(confirmed).isEmpty()
    }
}
