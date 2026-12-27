package dev.pedro.network

import dev.pedro.network.RolloutPlan.Delivery
import dev.pedro.network.RolloutPlan.Offer
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.time.Instant

class RolloutTrafficTest {
    private val plan = RolloutPlan
    private val enable = 1_750_000L
    private val disable = 25_000_000L
    private val schedule = plan.stream.mapIndexed { index, _ ->
        val tick = index / 4
        val time = tick * plan.stepUs
        Delivery(Offer(index + 1, time, time in enable until disable), 3L + tick, time + 100)
    }

    @Test
    fun `gate only the optional timestamp and keep all keys and offsets stable across versions`() {
        plan.verify(schedule, enable, disable)
        assertThat(plan.warmups.map { it.id }).hasSize(12).doesNotHaveDuplicates()
        assertThat(plan.end).isEqualTo(List(4) { 123L })
        assertThat(schedule.map { it.offer.input.id }).hasSize(480).doesNotHaveDuplicates()
        for ((index, delivery) in schedule.withIndex()) {
            val offer = delivery.offer
            val reading = Reading.parse(offer.body.toByteArray())
            assertThat(reading.eventId()).isEqualTo("roll-" + (index + 1).toString().padStart(4, '0'))
            assertThat(offer.input.partition).isEqualTo(index % 4)
            val expected = if (index / 4 in 4..48 step 2) {
                Instant.parse("2026-12-20T14:00:00Z").plusNanos((index + 1) * 1_000L)
            } else null
            assertThat(reading.observedAt()).isEqualTo(expected)
        }
    }

    @Test
    fun `reject missing offsets and offers outside the measured gate`() {
        val last = schedule.last()
        for (bad in listOf(last.copy(offset = last.offset + 1), last.copy(ackUs = 0),
            last.copy(offer = last.offer.copy(enabled = true)), last.copy(offer = last.offer.copy(number = 479)),
            last.copy(offer = last.offer.copy(sendUs = last.offer.sendUs + 2_000_001L), ackUs = last.ackUs + 2_000_001L))) {
            assertThatThrownBy { plan.verify(schedule.dropLast(1) + bad, enable, disable) }
                .isInstanceOf(IllegalStateException::class.java)
        }
        assertThatThrownBy { plan.verify(schedule.drop(1), enable, disable) }.isInstanceOf(IllegalStateException::class.java)
        assertThatThrownBy { last.row(0L) }.isInstanceOf(IllegalStateException::class.java)
    }

    @Test
    fun `both a legacy and an extended blocked reading must have a later extended witness on the same partition`() {
        for (number in listOf(161, 165)) {
            val blocked = schedule[number - 1]
            val retained = plan.retained(schedule.asReversed(), blocked)
            assertThat(retained.offer.number).isEqualTo(169)
            assertThat(retained.offer.observed).isNotNull()
            assertThatThrownBy { plan.retained(schedule.take(168), blocked) }.isInstanceOf(NoSuchElementException::class.java)
        }
    }

    @Test
    fun `precheck reads no SQL when healthy and rejects a pre-existing breach without dropping the ACK`() {
        val ack = schedule[120].copy(ackUs = 15_006_140L)
        val acks = listOf(ack)
        val budget = 5_000_000L
        val reports = mutableListOf<String>()
        RolloutPending(20_006_139L, acks, emptyMap()).requireHealthy(budget,
            { error("Unnecessary outbox query") }, { error("Unexpected diagnostic") })
        assertThatThrownBy {
            RolloutPending(20_006_140L, acks, emptyMap()).requireHealthy(budget, { 3L to 2L }, { reports.add(it) })
        }.isInstanceOf(IllegalStateException::class.java)
        assertThat(reports).containsExactly("ROLLOUT_PRECHECK ageUs=5000000 pending=3 leased=2")
        assertThat(RolloutPending(20_006_141L, acks, emptyMap()).ageUs).isEqualTo(5_000_001L)
        val effect = mapOf(ack.offer.input.id to 20_006_141L)
        assertThat(RolloutPending(20_006_141L, acks, effect).ageUs).isZero()
    }

    @Test
    fun `either blocked or sibling partition can fire the first fresh breach on C`() {
        val sibling = schedule[162]
        val blocked = schedule[163].copy(ackUs = sibling.ackUs + 500L)
        val budget = 5_000_000L
        for (cause in listOf(sibling, blocked)) {
            val sampleUs = cause.ackUs + budget
            val pending = RolloutPending(sampleUs, listOf(cause, blocked).distinct(), emptyMap())
            pending.requireCandidate(blocked, budget, 20_000_000L, sampleUs + 10L, listOf(2, 3))
        }
    }

    @Test
    fun `a stale or unrelated first breach cannot be attributed to a later blocked message`() {
        val budget = 5_000_000L
        val watch = 20_000_000L
        val blocked = schedule[163].copy(ackUs = watch + 200L)
        val trigger = blocked.ackUs + budget
        // C also exceeds the budget, but a different delivery was actually oldest.
        for (other in listOf(schedule[158], schedule[160])) {
            val pending = RolloutPending(trigger, listOf(blocked, other), emptyMap())
            assertThatThrownBy { pending.requireCandidate(blocked, budget, watch, trigger, listOf(2, 3)) }
                .isInstanceOf(IllegalStateException::class.java)
        }
        val fresh = RolloutPending(trigger, listOf(blocked), emptyMap())
        for (invalid in listOf(blocked.copy(ackUs = watch), blocked.copy(ackUs = trigger + 1), schedule[161])) {
            assertThatThrownBy { fresh.requireCandidate(invalid, budget, watch, trigger, listOf(2, 3)) }
                .isInstanceOf(IllegalStateException::class.java)
        }
    }

    @Test
    fun `a resolved ACK or a sub-budget sample cannot justify a trigger`() {
        val blocked = schedule[163]
        val budget = 5_000_000L
        val threshold = blocked.ackUs + budget
        val commits = mutableMapOf<String, Long>()
        val pending = RolloutPending(threshold, listOf(blocked), commits)
        val early = RolloutPending(threshold - 1, listOf(blocked), emptyMap())
        commits[blocked.offer.input.id] = threshold + 1
        for (invalid in listOf(pending, early)) {
            assertThatThrownBy {
                invalid.requireCandidate(blocked, budget, 20_000_000L, threshold + 1, listOf(2, 3))
            }.isInstanceOf(IllegalStateException::class.java)
        }
    }

    @Test
    fun `calculate rank per partition from first send to commit and count only strict breaches`() {
        val commits = schedule.associate {
            it.offer.input.id to it.offer.sendUs + it.offer.tick * 1_000L + it.offer.input.partition
        }
        val timing = plan.timings(schedule, commits, 113_000L)
        assertThat(timing["p95Us"]).isEqualTo(listOf(113_000L, 113_001L, 113_002L, 113_003L))
        assertThat(timing["overBudget"]).isEqualTo(27)
        assertThat(timing["extended"]).isEqualTo(92)
        assertThatThrownBy { plan.timings(schedule, commits - "roll-0001", 113_000L) }
            .isInstanceOf(NoSuchElementException::class.java)
    }

    @Test
    fun `only the publication ledger may count multiple outputs for the same business key`() {
        val ids = plan.expected.keys.toList()
        val replay = ids + listOf("warm-legacy-0", "roll-0001")
        assertThat(plan.counts(ids.reversed())).isEqualTo("1".repeat(492))
        assertThat(plan.counts(replay, true)).isEqualTo("2" + "1".repeat(11) + "2" + "1".repeat(479))
        for (invalid in listOf(ids.dropLast(1), ids.drop(1) + "roll-0001", ids + "unknown", replay)) {
            assertThatThrownBy { plan.counts(invalid) }.isInstanceOf(IllegalStateException::class.java)
        }
    }

    @Test
    fun `the output contract stays at six fields and replay cannot reset a commit time`() {
        var effects = 0
        val inbox = RolloutInbox({ ++effects == 1 }) { 1234L }
        val body = """{"eventId":"roll-0001","deviceId":"ONT-07","latencyMs":20,
            "region":"MG","team":"NOC-SOUTH","status":"HEALTHY"}"""
        fun message(offset: Long, json: String) =
            ConsumerRecord("network.enriched.v1", 0, offset, "roll-0001", json.toByteArray())
        for (invalid in listOf(message(1, body), message(0, body.replace("MG", "SP")),
            message(0, body.dropLast(1) + ""","observedAt":null}"""))) {
            assertThatThrownBy { inbox.observe(invalid) }.isInstanceOf(IllegalStateException::class.java)
        }
        assertThat(effects).isZero()
        inbox.observe(message(0, body))
        inbox.observe(message(1, body))
        assertThat(inbox.commits).containsOnlyKeys("roll-0001").containsEntry("roll-0001", 1234L)
        assertThat(inbox.outputs).hasSize(2)
    }

    @Test
    fun `quarantine accepts only the exact negative control pointers`() {
        val inbox = RolloutInbox({ error("No business effects for pointers") }) { 0L }
        fun failure(offset: Long, key: String, body: String = key) =
            ConsumerRecord("network.failed.v1", 0, offset, key, body.toByteArray())
        val first = "network.readings.v1:0:126"
        for (invalid in listOf(failure(0, "network.readings.v1:0:20"), failure(0, first, "payload"), failure(1, first))) {
            assertThatThrownBy { inbox.observe(invalid) }.isInstanceOf(IllegalStateException::class.java)
        }
        repeat(3) { inbox.observe(failure(it.toLong(), "network.readings.v1:0:${it + 126}")) }
        assertThat(inbox.pointers).hasSize(3)
        assertThat(inbox.commits).isEmpty()
    }
}
