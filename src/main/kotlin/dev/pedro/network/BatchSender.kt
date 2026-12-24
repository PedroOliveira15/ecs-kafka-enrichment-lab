package dev.pedro.network

import java.time.Duration
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ExecutionException
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException

class BatchSender(
    private val send: (Lease) -> CompletableFuture<*>,
    private val nanoTime: () -> Long = System::nanoTime
) {
    private val budget = Duration.ofSeconds(15).toNanos()

    /** Share one wait budget across the batch. Only definite acknowledgments may be marked. */
    fun acknowledged(batch: List<Lease>): List<Lease> {
        val start = nanoTime()
        fun remaining() = budget - (nanoTime() - start)
        val sent = mutableListOf<Pair<Lease, CompletableFuture<*>>>()
        for (row in batch) {
            if (remaining() <= 0) break
            if (Thread.currentThread().isInterrupted) throw InterruptedException()
            try {
                sent += row to send(row)
            } catch (_: RuntimeException) {
                // A synchronous producer failure can mean metadata is unavailable.
                // Stop adding work but preserve replies for the records already submitted.
                if (Thread.currentThread().isInterrupted) throw InterruptedException()
                break
            }
        }
        val completed = CompletableFuture.allOf(*sent.map { it.second }.toTypedArray())
        try {
            completed.get(remaining().coerceAtLeast(0), TimeUnit.NANOSECONDS)
        } catch (_: ExecutionException) {
            // A rejected record must not hide other successful replies.
        } catch (_: TimeoutException) {
            // An unknown outcome stays leased. A late acknowledgment can cause redelivery.
        }
        return sent.mapNotNull { (row, reply) ->
            row.takeIf { reply.isDone && !reply.isCompletedExceptionally }
        }
    }
}
