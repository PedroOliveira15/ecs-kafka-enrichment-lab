package dev.pedro.network

import org.apache.kafka.clients.consumer.ConsumerRecord
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test

class FailoverTrafficTest {
    private val traffic = FailoverTraffic

    @Test
    fun `offer four fresh readings per half second and replay the first tick of every ten`() {
        val plan = traffic.plan
        assertThat(traffic.warmups.map { it.partition }).containsExactly(0, 1, 2, 3)
        assertThat(traffic.measured.first()).isEqualTo(FailoverWorkload.sentinel)
        assertThat(traffic.stream).hasSize(720)
        assertThat(plan).hasSize(792)
        val ticks = plan.groupBy { it.dueUs }
        assertThat(ticks.keys).containsExactlyElementsOf(List(180) { it * 500_000L })
        for (i in 0 until 180) {
            val batch = ticks.getValue(i * 500_000L)
            val fresh = batch.take(4)
            assertThat(fresh.map { it.number }).isEqualTo(List(4) { 2 + 4 * i + it })
            assertThat(fresh.map { it.input.partition }).containsExactly(0, 1, 2, 3)
            if (i % 10 == 9) {
                assertThat(batch.drop(4).map { it.input }).isEqualTo(ticks.getValue((i - 9) * 500_000L).map { it.input })
            } else {
                assertThat(batch).hasSize(4)
            }
        }
        assertThat(traffic.end).containsExactly(200L, 199L, 199L, 199L)
        val acknowledged = listOf(traffic.sentinel) + plan.map { it.input }
        assertThat(FailoverWorkload.digest(acknowledged))
            .isEqualTo("1b995219705e84ec6b79cccbaedb9453df1eda0288bc9f386deb3ec2665047df")
    }

    @Test
    fun `warmup receipts are required but only the sentinel can have a second output`() {
        val ids = traffic.expected.keys.toList()
        assertThat(traffic.counts(ids.reversed())).isEqualTo("1".repeat(721))
        assertThat(traffic.counts(ids + traffic.sentinel.id, 2)).isEqualTo("2" + "1".repeat(720))
        for (invalid in listOf(ids.drop(1), ids.dropLast(1) + ids[5], ids.dropLast(1) + "extra", ids + traffic.sentinel.id)) {
            assertThatThrownBy { traffic.counts(invalid) }.isInstanceOf(IllegalStateException::class.java)
        }
    }

    @Test
    fun `the sampler preserves absent positions separately from real offsets`() {
        val sample = FailoverTrafficSampler.Sample(20, listOf(3L, 2L, null, 2L), listOf(null, 1L, 0L, 2L))
        val row = sample.row()
        assertThat(row[0]).isEqualTo(20L)
        assertThat(row[1]).isEqualTo(listOf(3L, 2L, null, 2L))
        assertThat(row[2]).isEqualTo(listOf(null, 1L, 0L, 2L))
    }

    @Test
    fun `a correct final count cannot hide a gap or a callback predating its send`() {
        val next = longArrayOf(2, 1, 1, 1)
        val sent = traffic.plan.map {
            FailoverTraffic.Delivery(it, next[it.input.partition]++, it.dueUs, it.dueUs + 20)
        }
        traffic.verify(sent)
        assertThat(sent.first().row()).containsExactly(2L, 0L, 2L, 0L, 20L)
        for (bad in listOf(sent.last().copy(offset = 999), sent.last().copy(ackUs = 0))) {
            assertThatThrownBy { traffic.verify(sent.dropLast(1) + bad) }.isInstanceOf(IllegalStateException::class.java)
        }
    }

    @Test
    fun `the consumer checks status and contiguous offsets before accepting a reading`() {
        val input = traffic.sentinel
        val valid = """{"eventId":"${input.id}","deviceId":"ONT-07","latencyMs":${input.latency},
            "status":"HEALTHY","region":"MG","team":"NOC-SOUTH"}"""
        fun record(offset: Long, body: String) =
            ConsumerRecord("network.enriched.v1", 0, offset, input.id, body.toByteArray())
        var calls = 0
        val observer = FailoverTrafficObserver { ++calls == 1 }
        for (invalid in listOf(record(1, valid), record(0, valid.replace("HEALTHY", "DEGRADED")),
            record(0, valid.replace("MG", "SP")), record(0, valid.replace(input.id, "other")))) {
            assertThatThrownBy { observer.observe(invalid) }.isInstanceOf(IllegalStateException::class.java)
        }
        assertThat(calls).isZero()
        observer.observe(record(0, valid))
        observer.observe(record(1, valid))
        assertThat(calls).isEqualTo(2)
        assertThat(observer.record(1)?.key()).isEqualTo(input.id)
        assertThatThrownBy { FailoverTrafficObserver { false }.observe(record(0, valid)) }
            .isInstanceOf(IllegalStateException::class.java)
    }

    @Test
    fun `cancelling the scheduler stops even an overdue tick`() {
        val clock = FailoverTrafficClock()
        Thread.currentThread().interrupt()
        try {
            assertThatThrownBy { clock.waitUntil(0) }.isInstanceOf(InterruptedException::class.java)
        } finally {
            Thread.interrupted()
        }
    }
}
