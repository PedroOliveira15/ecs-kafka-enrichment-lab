package dev.pedro.rollout

import dev.pedro.network.Lease
import dev.pedro.network.OutboxStore
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.awaitility.Awaitility.await
import org.junit.jupiter.api.Test
import org.springframework.context.annotation.AnnotationConfigApplicationContext
import java.time.Duration
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit.SECONDS

class PublicationDrainTest {
    private val first = Lease("a", "{}", 1)
    private val second = Lease("b", "{}", 2)
    private val batch = listOf(first, second)

    @Test
    fun `the publisher sees the same drain as the launcher`() {
        AnnotationConfigApplicationContext().use { context ->
            context.beanFactory.registerSingleton("jdbcOutboxStore", store())
            context.register(DrainConfiguration::class.java)
            context.refresh()
            val publisherStore = context.getBean(OutboxStore::class.java)
            val drain = context.getBean(PublicationDrain::class.java)
            assertThat(publisherStore).isSameAs(drain)
            assertThat(publisherStore.claim(2)).isEqualTo(batch)
            publisherStore.confirm(batch.reversed())
            drain.drain(Duration.ZERO)
            assertThat(publisherStore.claim(2)).isEmpty()
        }
    }

    @Test
    fun `an admitted claim must finish SQL and confirmation even if drain starts before claim returns`() {
        val entered = CountDownLatch(1)
        val release = CountDownLatch(1)
        val confirming = CountDownLatch(1)
        val committed = CountDownLatch(1)
        val subject = PublicationDrain(store(
            claimRows = {
                entered.countDown()
                check(release.await(15, SECONDS))
                batch
            },
            confirmRows = { rows ->
                confirming.countDown()
                check(committed.await(15, SECONDS))
                rows.map { Duration.ZERO }
            }
        ))
        Executors.newFixedThreadPool(2).use { pool ->
            val claim = pool.submit<List<Lease>> { subject.claim(2) }
            try {
                check(entered.await(10, SECONDS))
                val stopped = pool.submit<Unit> { subject.drain(Duration.ofSeconds(20)) }
                await().atMost(10, SECONDS).until { subject.draining }
                assertThat(stopped.isDone).isFalse()
                assertThat(subject.claim(1)).isEmpty()
                release.countDown()
                val leases = claim.get(10, SECONDS)
                assertThat(stopped.isDone).isFalse()
                val confirmation = pool.submit<List<Duration>> { subject.confirm(leases) }
                check(confirming.await(10, SECONDS))
                assertThat(stopped.isDone).isFalse()
                committed.countDown()
                assertThat(confirmation.get(10, SECONDS)).hasSize(2)
                stopped.get(10, SECONDS)
                assertThat(subject.claim(1)).isEmpty()
            } finally {
                release.countDown()
                committed.countDown()
            }
        }
    }

    @Test
    fun `empty polls do not count as leases and independent batches can finish in reverse order`() {
        val batches = listOf(emptyList(), listOf(first), listOf(second)).iterator()
        val subject = PublicationDrain(store(claimRows = { batches.next() }))
        assertThat(subject.claim(1)).isEmpty()
        val a = subject.claim(1)
        val b = subject.claim(1)
        subject.confirm(b)
        subject.confirm(a)
        subject.drain(Duration.ZERO)
        subject.drain(Duration.ZERO)
        assertThat(subject.claim(1)).isEmpty()
    }

    @Test
    fun `an unacknowledged send times out and a late SQL success cannot rescue the proof`() {
        val subject = PublicationDrain(store())
        val leases = subject.claim(2)
        assertThatThrownBy { subject.drain(Duration.ZERO) }
            .isInstanceOf(IllegalStateException::class.java).hasMessageContaining("timed out")
        assertThat(subject.claim(2)).isEmpty()
        assertThat(subject.confirm(leases)).hasSize(2)
        reject(subject)
    }

    @Test
    fun `partial duplicate and wrong-attempt acknowledgements cannot count as a full batch`() {
        for (subset in listOf(listOf(first), listOf(first, first), listOf(first, second.copy(attempt = 3)))) {
            val unrelated = listOf(Lease("c", "{}", 1))
            val batches = listOf(batch, unrelated).iterator()
            val subject = PublicationDrain(store(claimRows = { batches.next() }))
            subject.claim(2)
            assertThat(subject.confirm(subset)).hasSize(subset.size)
            assertThat(subject.claim(2)).isEqualTo(unrelated)
            assertThat(subject.confirm(unrelated)).hasSize(1)
            reject(subject)
        }
    }

    @Test
    fun `a full Kafka acknowledgement with a partial SQL update fails proof only`() {
        val subject = PublicationDrain(store(confirmRows = { listOf(Duration.ZERO) }))
        assertThat(subject.confirm(subject.claim(2))).containsExactly(Duration.ZERO)
        reject(subject)
    }

    @Test
    fun `a second lease for the same pending event cannot hide a lost attempt`() {
        val leases = listOf(first, first.copy(attempt = 2)).iterator()
        val subject = PublicationDrain(store(claimRows = { listOf(leases.next()) }))
        val original = subject.claim(1)
        val retry = subject.claim(1)
        subject.confirm(retry)
        subject.confirm(original)
        reject(subject)
    }

    @Test
    fun `both SQL failures retain the original exception and poison the proof`() {
        val failure = IllegalStateException("simulated SQL failure")
        for (delegate in listOf(store(claimRows = { throw failure }), store(confirmRows = { throw failure }))) {
            val subject = PublicationDrain(delegate)
            assertThatThrownBy { subject.confirm(subject.claim(2)) }.isSameAs(failure)
            reject(subject)
        }
    }

    private fun reject(subject: PublicationDrain) {
        assertThatThrownBy { subject.drain(Duration.ZERO) }
            .isInstanceOf(IllegalStateException::class.java).hasMessageContaining("Incomplete")
    }

    private fun store(
        claimRows: (Int) -> List<Lease> = { batch.take(it) },
        confirmRows: (List<Lease>) -> List<Duration> = { rows -> rows.map { Duration.ZERO } }
    ) = object : OutboxStore {
        override fun claim(limit: Int) = claimRows(limit)
        override fun confirm(acknowledged: List<Lease>) = confirmRows(acknowledged)
    }
}
