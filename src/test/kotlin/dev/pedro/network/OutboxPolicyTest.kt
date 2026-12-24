package dev.pedro.network

import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatIllegalArgumentException
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource

class OutboxPolicyTest {
    private val policy = OutboxPolicy(16, 1000)

    @Test
    fun `empty queue backs off to a bounded wait`() {
        val delays = List(9) {
            policy.after(PollResult.EMPTY)
            policy.delayMs
        }
        assertThat(delays).containsExactly(25L, 50L, 100L, 200L, 400L, 800L, 1000L, 1000L, 1000L)
    }

    @Test
    fun `work resets a long idle streak and the next empty starts at 25 ms`() {
        repeat(20) { policy.after(PollResult.EMPTY) }
        policy.after(PollResult.WORK)
        assertThat(policy.delayMs).isEqualTo(5)
        policy.after(PollResult.EMPTY)
        assertThat(policy.delayMs).isEqualTo(25)
    }

    @Test
    fun `a failed batch waits before probing the dependency again`() {
        policy.after(PollResult.WORK)
        policy.after(PollResult.FAILURE)
        assertThat(policy.delayMs).isEqualTo(1000)
    }

    @ParameterizedTest
    @CsvSource("0,1000", "65,1000", "1,99", "16,5001")
    fun `rejects unsafe limits`(size: Int, delay: Long) {
        assertThatIllegalArgumentException().isThrownBy { OutboxPolicy(size, delay) }
    }
}
