package dev.pedro.network

import java.util.concurrent.TimeUnit

/** The first input stays isolated for the existing ACK gate. Only new IDs enter the latency cohort. */
internal object FailoverTraffic {
    const val tickUs = 500_000L
    const val ticks = 180
    val warmups = List(4) { FailoverInput("traffic-warmup-$it", it, 10) }
    val sentinel = FailoverWorkload.sentinel
    val stream = List(ticks * 4) { FailoverWorkload.unique[it + 1].copy(partition = it % 4) }
    val measured = listOf(sentinel) + stream
    val expected = (warmups + measured).associateBy { it.id }

    data class Offer(val number: Int, val dueUs: Long) {
        val input = measured[number - 1]
    }

    data class Delivery(val offer: Offer, val offset: Long, val sendUs: Long, val ackUs: Long) {
        val partition = offer.input.partition
        fun row() = longArrayOf(offer.number.toLong(), partition.toLong(), offset, sendUs, ackUs)
    }

    // At the end of each ten-tick block, replay its first four keys on the original partitions.
    val plan = buildList {
        for (tick in 0 until ticks) {
            val due = tick * tickUs
            for (p in 0..3) add(Offer(2 + 4 * tick + p, due))
            if (tick % 10 == 9) for (p in 0..3) add(Offer(2 + 4 * (tick - 9) + p, due))
        }
    }
    val start = List(4) { 1L }
    val end = start.mapIndexed { p, low ->
        low + (if (p == sentinel.partition) 1 else 0) + plan.count { it.input.partition == p }
    }

    fun verify(deliveries: List<Delivery>) {
        val next = start.toLongArray()
        next[sentinel.partition]++
        val lastAck = LongArray(4)
        check(deliveries.map { it.offer } == plan)
        var lastSend = 0L
        for (d in deliveries) {
            val p = d.partition
            check(d.offset == next[p] && d.sendUs >= lastSend && d.sendUs >= d.offer.dueUs)
            check(d.ackUs >= d.sendUs && d.ackUs >= lastAck[p])
            next[p]++
            lastAck[p] = d.ackUs
            lastSend = d.sendUs
        }
        check(next.toList() == end)
    }

    fun counts(ids: List<String>, sentinelCopies: Int = 1): String {
        val counts = ids.groupingBy { it }.eachCount()
        check(counts.keys == expected.keys && warmups.all { counts[it.id] == 1 })
        return measured.joinToString("") { input ->
            val n = counts.getValue(input.id)
            check(n == if (input == sentinel) sentinelCopies else 1)
            n.toString()
        }
    }
}

internal class FailoverTrafficClock {
    private val origin = System.nanoTime()
    fun us() = (System.nanoTime() - origin) / 1_000L

    fun waitUntil(dueUs: Long) {
        while (true) {
            if (Thread.interrupted()) throw InterruptedException()
            val remaining = dueUs * 1_000L - (System.nanoTime() - origin)
            if (remaining <= 0) return
            TimeUnit.NANOSECONDS.sleep(remaining)
        }
    }
}
