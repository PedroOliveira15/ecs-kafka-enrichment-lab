package dev.pedro.network

import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test

class FailoverWorkloadTest {
    private val workload = FailoverWorkload
    private val ids = workload.unique.map { it.id }

    @Test
    fun `the measured waves exclude warmup and replay 25 unchanged readings per partition`() {
        val measured = listOf(workload.sentinel) + workload.witnesses + workload.remaining
        assertThat(measured.take(1000)).isEqualTo(workload.unique)
        assertThat(measured).hasSize(1100).doesNotContain(workload.warmup)
        assertThat(workload.witnesses.map { it.partition }).containsExactlyInAnyOrder(0, 1, 2, 3)
        val replays = measured.drop(1000)
        assertThat(replays.distinct()).hasSize(100)
        assertThat(replays.groupingBy { it.partition }.eachCount()).isEqualTo((0..3).associateWith { 25 })
        for (input in replays) assertThat(input).isEqualTo(workload.expected.getValue(input.id))
        assertThat(workload.digest(measured))
            .isEqualTo("6c96c51668125d5c73513e486ad57d57a3bd95b00e9547f497485f2ecbb7f182")
        assertThat(workload.digest(measured.reversed())).isNotEqualTo(workload.digest(measured))
    }

    @Test
    fun `losing an ID and applying another twice cannot pass even with 1000 increments`() {
        val sameTotal = ids.drop(1) + ids.last()
        assertThat(sameTotal).hasSize(1000)
        assertThatThrownBy { workload.counts(sameTotal) }.isInstanceOf(IllegalStateException::class.java)
        assertThatThrownBy { workload.counts(ids.drop(1) + "unexpected") }.isInstanceOf(IllegalStateException::class.java)
    }

    @Test
    fun `only the acknowledged ID can have a second output and no ID can have a second effect`() {
        val retry = ids.reversed() + workload.sentinel.id
        assertThat(workload.counts(ids.reversed())).isEqualTo("1".repeat(1000))
        assertThat(workload.counts(retry, 2)).isEqualTo("2" + "1".repeat(999))
        assertThatThrownBy { workload.counts(ids + ids.last(), 2) }.isInstanceOf(IllegalStateException::class.java)
        assertThatThrownBy { workload.counts(retry) }.isInstanceOf(IllegalStateException::class.java)
    }
}
