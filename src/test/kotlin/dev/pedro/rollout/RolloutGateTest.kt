package dev.pedro.rollout

import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test

class RolloutGateTest {
    private val versions = mapOf("worker-a" to "B", "worker-b" to "B")
    private val assigned = mapOf("worker-b" to listOf(0, 1), "worker-a" to listOf(2, 3))

    @Test
    fun `a partially sent tick cannot become the canary fault`() {
        assertThat(RolloutGate.firstEligible(20_000_000L)).isEqualTo(165)
        assertThat(RolloutGate.firstEligible(20_499_999L)).isEqualTo(165)
        assertThat(RolloutGate.firstEligible(20_500_000L)).isEqualTo(169)
        for (instant in listOf(-1L, 59_500_000L)) {
            assertThatThrownBy { RolloutGate.firstEligible(instant) }.isInstanceOf(IllegalArgumentException::class.java)
        }
    }

    @Test
    fun `both slots need the compatible fallback before enabling the producer`() {
        RolloutGate.compatible(versions, assigned)
        for (other in listOf("A", "C", "unknown")) {
            for (slot in versions.keys) {
                assertThatThrownBy { RolloutGate.compatible(versions + (slot to other), assigned) }
                    .isInstanceOf(IllegalStateException::class.java)
            }
        }
    }

    @Test
    fun `missing duplicate and unassigned partitions invalidate the gate`() {
        for (bad in listOf(
            assigned - "worker-a",
            assigned + ("worker-a" to listOf(2)),
            assigned + ("worker-a" to listOf(1, 2, 3)),
            mapOf("worker-a" to (0..3).toList(), "worker-b" to emptyList())
        )) {
            assertThatThrownBy { RolloutGate.compatible(versions, bad) }
                .isInstanceOf(IllegalStateException::class.java)
        }
    }

    @Test
    fun `an outstanding effect triggers on the first sample at the budget boundary`() {
        var now = 0L
        val start = 20_000_000L
        val decision = RolloutGate.observe(start, { now }, { now - start }, { now = it })
        assertThat(decision.triggerUs).isEqualTo(start + RolloutGate.budgetUs)
        assertThat(decision.samples.first()).containsExactly(start, 0L)
        assertThat(decision.samples.last()).containsExactly(25_000_000L, 5_000_000L)
        assertThat(decision.samples.dropLast(1).all { it[1] < RolloutGate.budgetUs }).isTrue()
    }

    @Test
    fun `a drain before the deadline keeps the full observation window`() {
        var now = 0L
        val decision = RolloutGate.observe(0L, { now }, { now % RolloutGate.budgetUs }, { now = it })
        assertThat(decision.triggerUs).isNull()
        assertThat(decision.samples.last()).containsExactly(6_000_000L, 1_000_000L)
    }

    @Test
    fun `an impossible age or a suspended sampler cannot pass as healthy`() {
        for (age in listOf(-1L, 2L)) {
            assertThatThrownBy { RolloutGate.observe(1L, { 1L }, { age }, {}) }
                .isInstanceOf(IllegalStateException::class.java)
        }
        assertThatThrownBy { RolloutGate.observe(0L, { 2_000_000L }, { 0L }, {}) }
            .isInstanceOf(IllegalStateException::class.java)
    }
}
