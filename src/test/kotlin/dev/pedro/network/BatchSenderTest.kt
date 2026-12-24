package dev.pedro.network

import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import java.util.concurrent.CompletableFuture
import java.util.concurrent.TimeUnit

class BatchSenderTest {
    private val rows = (1..3).map { Lease("id-$it", "{}", 1) }

    @Test
    fun `submits the next record without waiting for the first ack`() {
        val first = CompletableFuture<Unit>()
        val sender = BatchSender(send = {
            when (it) {
                rows.first() -> first
                else -> {
                    first.complete(Unit)
                    CompletableFuture.completedFuture(Unit)
                }
            }
        })
        assertThat(sender.acknowledged(rows)).containsExactlyElementsOf(rows)
    }

    @Test
    fun `a failed or cancelled future cannot mark its row`() {
        val sender = BatchSender(send = {
            when (it) {
                rows[0] -> CompletableFuture.failedFuture<Unit>(IllegalStateException())
                rows[1] -> CompletableFuture<Unit>().apply { cancel(false) }
                else -> CompletableFuture.completedFuture(Unit)
            }
        })
        assertThat(sender.acknowledged(rows)).containsExactly(rows[2])
    }

    @Test
    fun `one shared deadline stops dispatch and excludes unresolved records`() {
        var time = 0L
        val sent = mutableListOf<Lease>()
        val pending = CompletableFuture<Unit>()
        val sender = BatchSender(send = {
            sent += it
            time += TimeUnit.SECONDS.toNanos(8)
            if (sent.size == 1) pending else CompletableFuture.completedFuture(Unit)
        }, nanoTime = { time })
        val confirmed = sender.acknowledged(rows)
        pending.complete(Unit)
        assertThat(sent).containsExactly(rows[0], rows[1])
        assertThat(confirmed).containsExactly(rows[1])
    }

    @Test
    fun `synchronous producer failure preserves earlier acknowledgments`() {
        val sender = BatchSender(send = {
            if (it == rows[1]) error("Producer unavailable")
            CompletableFuture.completedFuture(Unit)
        })
        assertThat(sender.acknowledged(rows)).containsExactly(rows.first())
    }
}
