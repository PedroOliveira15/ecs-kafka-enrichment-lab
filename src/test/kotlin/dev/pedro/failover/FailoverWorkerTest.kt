package dev.pedro.failover

import dev.pedro.network.Lease
import dev.pedro.network.OutboxStore
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.consumer.MockConsumer
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.springframework.context.annotation.AnnotationConfigApplicationContext
import org.springframework.core.env.SystemEnvironmentPropertySource
import org.springframework.jdbc.datasource.DriverManagerDataSource
import org.springframework.kafka.listener.RecordInterceptor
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
    fun `only the other publisher defers claims until the first committed lease and checks just once after release`() {
        var available = false
        var checks = 0
        val follower = WaitingPublisher(delegate) {
            checks++
            available
        }
        assertThat(follower.claim(1)).isEmpty()
        assertThat(follower.claim(2)).isEmpty()
        available = true
        assertThat(follower.claim(1)).containsExactly(other)
        assertThat(follower.claim(2)).containsExactlyElementsOf(batch)
        assertThat(checks).isEqualTo(3)
        follower.confirm(batch)
        assertThat(confirmed).containsExactly(batch)
    }

    @Test
    fun `a failed lease check cannot unlock the second publisher`() {
        var checks = 0
        val follower = WaitingPublisher(delegate) {
            if (checks++ == 0) error("Lease query timed out")
            false
        }
        assertThatThrownBy { follower.claim(1) }.hasMessage("Lease query timed out")
        assertThat(follower.claim(1)).isEmpty()
        assertThat(checks).isEqualTo(2)
    }

    @Test
    fun `the selected publisher and unmodified rounds both pass through without a database lookup`() {
        val configuration = FailoverConfiguration()
        val disconnected = DriverManagerDataSource()
        for (worker in listOf("worker-a", "worker-b")) {
            for (lead in listOf("", worker)) {
                val store = configuration.gatedStore(delegate, disconnected, worker, "control", lead)
                assertThat(store.claim(2)).containsExactlyElementsOf(batch)
            }
        }
        assertThatThrownBy { configuration.gatedStore(delegate, disconnected, "worker-a", "crash", "other") }
            .isInstanceOf(IllegalArgumentException::class.java)
    }

    @Test
    fun `an environment opt in adds the pause interceptor only to control rounds`() {
        for (enabled in listOf(false, true)) {
            AnnotationConfigApplicationContext().use { context ->
                val settings = mutableMapOf<String, Any>("FAILOVER_WORKER_ID" to "worker-a", "FAILOVER_MODE" to "control")
                if (enabled) settings["FAILOVER_SHORT_PAUSE"] = "true"
                context.environment.propertySources.addFirst(SystemEnvironmentPropertySource("test", settings))
                context.beanFactory.registerSingleton("jdbcOutboxStore", delegate)
                context.beanFactory.registerSingleton("dataSource", DriverManagerDataSource())
                context.register(FailoverConfiguration::class.java)
                context.refresh()
                assertThat(context.getBeansOfType(RecordInterceptor::class.java)).hasSize(if (enabled) 1 else 0)
            }
        }
        assertThatThrownBy { FailoverConfiguration().pauseInterceptor("crash") }.isInstanceOf(IllegalArgumentException::class.java)
    }

    @Test
    fun `only the first matching partition zero record pauses and reports the measured interval`() {
        var time = 125L
        val log = mutableListOf<String>()
        val pause = shortPause(now = { time }, sleep = { time += it + 1 }, report = { log.add(it) })
        MockConsumer<Any, Any>("earliest").use { consumer ->
            fun send(topic: String = "network.readings.v1", partition: Int = 0, key: String = "fail-0242") {
                val record = ConsumerRecord<Any, Any>(topic, partition, 0L, key, byteArrayOf())
                assertThat(pause.intercept(record, consumer)).isSameAs(record)
            }
            send(topic = "other")
            send(partition = 1)
            send(key = "fail-0243")
            assertThat(log).isEmpty()
            send()
            send()
            assertThat(log).containsExactly("PARTITION_PAUSE 125 3126")
            assertThat(time).isEqualTo(3126L)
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
