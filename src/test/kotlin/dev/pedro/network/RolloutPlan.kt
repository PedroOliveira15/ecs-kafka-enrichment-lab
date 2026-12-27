package dev.pedro.network

import java.time.Instant

/** Every arm schedules the same business keys. Only the additive field is gated by the rollout. */
internal object RolloutPlan {
    const val ticks = 120
    const val stepUs = 500_000L
    val phases = listOf("legacy", "mixed", "compatible")
    val warmups = phases.flatMap { phase -> List(4) { FailoverInput("warm-$phase-$it", it, 10) } }
    val stream = List(ticks * 4) { index ->
        FailoverInput("roll-" + (index + 1).toString().padStart(4, '0'), index % 4, 20 + index % 300)
    }
    val expected = (warmups + stream).associateBy { it.id }
    val end = List(4) { phases.size.toLong() + ticks }
    val rejected = List(3) { "network.readings.v1:0:${end[0] + 3 + it}" }
    private val epoch = Instant.parse("2026-12-20T14:00:00Z")

    data class Offer(val number: Int, val sendUs: Long, val enabled: Boolean) {
        val input = stream[number - 1]
        val tick = (number - 1) / 4
        val observed = if (enabled && tick % 2 == 0) epoch.plusNanos(number * 1_000L) else null
        val body = observed?.let { extend(input, it) } ?: input.body
    }

    data class Delivery(val offer: Offer, val offset: Long, val ackUs: Long) {
        fun row(effectUs: Long): LongArray {
            check(effectUs >= offer.sendUs)
            return longArrayOf(offer.number.toLong(), offer.input.partition.toLong(), offset, offer.sendUs, ackUs,
                effectUs, if (offer.observed == null) 0 else 1)
        }
    }

    fun extend(input: FailoverInput, observed: Instant): String =
        input.body.dropLast(1) + ""","observedAt":"$observed"}"""

    fun verify(ordered: List<Delivery>, enabledUs: Long, disabledUs: Long) {
        check(enabledUs in 0 until disabledUs && ordered.size == stream.size)
        var previous = -1L
        ordered.forEachIndexed { index, delivery ->
            val offer = delivery.offer
            check(offer.number == index + 1 && offer.sendUs >= previous)
            check(offer.sendUs - offer.tick * stepUs in 0..2_000_000L)
            check(offer.enabled == (offer.sendUs in enabledUs until disabledUs))
            check(delivery.offset == phases.size.toLong() + offer.tick && delivery.ackUs >= offer.sendUs)
            previous = offer.sendUs
        }
        for (partition in 0..3) {
            val deliveries = ordered.filter { it.offer.input.partition == partition }
            check(deliveries.any { it.offer.observed != null })
            check(deliveries.any { it.offer.sendUs >= disabledUs })
        }
    }

    fun retained(frozen: List<Delivery>, blocked: Delivery): Delivery =
        frozen.filter {
            it.offer.input.partition == blocked.offer.input.partition &&
                it.offset > blocked.offset && it.offer.observed != null
        }.minBy { it.offset }

    fun timings(ordered: List<Delivery>, commits: Map<String, Long>, budgetUs: Long): Map<String, Any> {
        val rows = ordered.map { it.row(commits.getValue(it.offer.input.id)) }
        val p95 = List(4) { p ->
            val latencies = rows.filter { it[1] == p.toLong() }.map { it[5] - it[3] }.sorted()
            check(latencies.size == ticks)
            latencies[(latencies.size * 95 + 99) / 100 - 1]
        }
        return mapOf("rows" to rows, "p95Us" to p95, "overBudget" to rows.count { it[5] - it[3] > budgetUs },
            "extended" to ordered.count { it.offer.observed != null })
    }

    fun counts(ids: Collection<String>, allowRedelivery: Boolean = false): String {
        val counts = ids.groupingBy { it }.eachCount()
        check(counts.keys == expected.keys)
        val limit = if (allowRedelivery) 9 else 1
        check(counts.values.all { it in 1..limit })
        return expected.keys.joinToString("") { counts.getValue(it).toString() }
    }
}
