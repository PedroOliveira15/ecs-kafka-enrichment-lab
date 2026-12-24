package dev.pedro.network

import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Component

enum class PollResult { WORK, EMPTY, FAILURE }

@Component
class OutboxPolicy(
    @Value("\${outbox.batch-size}") val batchSize: Int,
    @Value("\${outbox.idle-limit-ms}") private val idleLimitMs: Long
) {
    init {
        require(batchSize in 1..64) { "outbox.batch-size must be between 1 and 64" }
        require(idleLimitMs in 100..5000) { "outbox.idle-limit-ms must be between 100 and 5000" }
    }

    // A single trigger owns this state. Micrometer can sample the delay on another thread.
    @Volatile
    var delayMs: Long = 0
        private set

    fun after(result: PollResult) {
        delayMs = when (result) {
            PollResult.WORK -> 5L
            PollResult.EMPTY -> (delayMs * 2).coerceIn(25L, idleLimitMs)
            PollResult.FAILURE -> idleLimitMs
        }
    }
}
