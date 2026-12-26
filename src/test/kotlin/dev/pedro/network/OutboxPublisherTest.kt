package dev.pedro.network

import io.micrometer.prometheusmetrics.PrometheusConfig
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Test
import java.time.Duration
import java.util.concurrent.CompletableFuture

class OutboxPublisherTest {
    private val registry = PrometheusMeterRegistry(PrometheusConfig.DEFAULT)
    private val policy = OutboxPolicy(2, 1000)
    private val metrics = WorkerMetrics(registry, policy)
    private val store = TestStore()
    private val acknowledged = mutableSetOf("reading-A", "reading-B")
    private val sender = BatchSender(send = {
        if (it.eventId in acknowledged) CompletableFuture.completedFuture(Unit)
        else CompletableFuture.failedFuture<Unit>(IllegalStateException("test failure"))
    })
    private val publisher = OutboxPublisher(store, sender, policy, metrics)

    @AfterEach
    fun close() = registry.close()

    @Test
    fun `records a bounded successful batch without exposing identifiers or bodies`() {
        publisher.run()
        assertThat(store.confirmed).hasSize(2)
        assertThat(policy.delayMs).isEqualTo(5)
        assertThat(registry.get("lab.outbox.delivery").timer().count()).isEqualTo(2)
        assertThat(registry.scrape()).contains("lab_outbox_delivery_seconds_bucket")
            .doesNotContain("reading-A", "reading-B", "private-content")
    }

    @Test
    fun `empty claims neither send nor mark any rows`() {
        store.queue = emptyList()
        publisher.run()
        assertThat(store.confirmCalls).isZero()
        assertThat(registry.get("lab.outbox.delay.seconds").gauge().value()).isEqualTo(0.025)
        assertThat(registry.get("lab.outbox.polls").tag("result", "empty").counter().count()).isOne()
    }

    @Test
    fun `a partial ack marks only the successful lease and backs off`() {
        acknowledged.remove("reading-A")
        publisher.run()
        assertThat(store.confirmed).containsExactly(Lease("reading-B", "private-content", 2))
        assertThat(registry.get("lab.outbox.unconfirmed").counter().count()).isOne()
        assertThat(metrics.confirmationFailures.count()).isZero()
        assertThat(policy.delayMs).isEqualTo(1000)
    }

    @Test
    fun `stale confirmations never inflate the delivery histogram`() {
        store.expired = true
        publisher.run()
        assertThat(registry.get("lab.outbox.stale").counter().count()).isEqualTo(2.0)
        assertThat(metrics.confirmationFailures.count()).isZero()
        assertThat(registry.get("lab.outbox.delivery").timer().count()).isZero()
        assertThat(policy.delayMs).isEqualTo(1000)
    }

    @Test
    fun `claim errors are separate from confirmation failures`() {
        store.rejectClaim = true
        publisher.run()
        assertThat(store.confirmCalls).isZero()
        assertThat(registry.get("lab.outbox.polls").tag("result", "failure").counter().count()).isOne()
        assertThat(metrics.confirmationFailures.count()).isZero()
    }

    @Test
    fun `a batch without acknowledgments never attempts confirmation`() {
        acknowledged.clear()
        publisher.run()
        assertThat(store.confirmCalls).isZero()
        assertThat(registry.get("lab.outbox.unconfirmed").counter().count()).isEqualTo(2.0)
        assertThat(metrics.confirmationFailures.count()).isZero()
        assertThat(policy.delayMs).isEqualTo(1000)
    }

    @Test
    fun `database failure after acknowledgment leaves the batch recoverable`() {
        store.unavailable = true
        publisher.run()
        assertThat(registry.get("lab.outbox.polls").tag("result", "failure").counter().count()).isOne()
        assertThat(registry.get("lab.outbox.delivery").timer().count()).isZero()
        assertThat(metrics.confirmationFailures.count()).isOne()
        assertThat(registry.scrape()).contains("lab_outbox_confirmation_failures_total 1")
            .doesNotContain("reading-A", "reading-B", "private-content")
        store.unavailable = false
        publisher.run()
        assertThat(registry.get("lab.outbox.delivery").timer().count()).isEqualTo(2)
        assertThat(metrics.confirmationFailures.count()).isOne()
        assertThat(policy.delayMs).isEqualTo(5)
    }

    private class TestStore : OutboxStore {
        var queue = listOf(
            Lease("reading-A", "private-content", 1),
            Lease("reading-B", "private-content", 2),
            Lease("reading-C", "private-content", 1)
        )
        var confirmed = emptyList<Lease>()
        var expired = false
        var rejectClaim = false
        var unavailable = false
        var confirmCalls = 0

        override fun claim(limit: Int): List<Lease> {
            check(!rejectClaim)
            return queue.take(limit)
        }

        override fun confirm(acknowledged: List<Lease>): List<Duration> {
            confirmCalls++
            check(!unavailable)
            if (expired) return emptyList()
            confirmed = acknowledged
            return acknowledged.map { Duration.ofMillis(40) }
        }
    }
}
