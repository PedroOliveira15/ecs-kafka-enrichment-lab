package dev.pedro.network

import dev.pedro.network.RolloutPlan.Delivery
import dev.pedro.network.RolloutPlan.Offer

/** A single producer thread follows the planned times regardless of group state or effect throughput. */
internal class RolloutFeed(
    private val clock: FailoverTrafficClock,
    private val commits: Map<String, Long>
) {
    private val acks = mutableMapOf<Int, Delivery>()
    private var enabledUs = -1L
    var cutUs = -1L
        private set
    private var previousUs = -1L

    // Keep flag transitions and acknowledgments unambiguous even on a microsecond boundary.
    private fun stamp(): Long {
        var now = clock.us()
        while (now <= previousUs) {
            Thread.onSpinWait()
            now = clock.us()
        }
        previousUs = now
        return now
    }

    @Synchronized
    fun enable(): Long {
        check(enabledUs < 0)
        enabledUs = stamp()
        return enabledUs
    }

    @Synchronized
    fun disable(): Long {
        check(enabledUs >= 0 && cutUs < 0)
        cutUs = stamp()
        return cutUs
    }

    @Synchronized
    private fun offer(number: Int): Offer = Offer(number, stamp(), enabledUs >= 0 && cutUs < 0)

    @Synchronized
    private fun acknowledged(offer: Offer, offset: Long) {
        acks[offer.number] = Delivery(offer, offset, stamp())
    }

    @Synchronized
    fun pendingUs(): Long {
        val at = clock.us()
        val oldest = acks.values.asSequence().filter {
            val effect = commits[it.offer.input.id]
            effect == null || effect > at
        }.minOfOrNull { it.ackUs }
        return if (oldest == null) 0L else at - oldest
    }

    @Synchronized
    fun cut(): List<Delivery> {
        check(cutUs >= 0)
        return acks.values.filter { it.ackUs <= cutUs }.also { check(it.isNotEmpty()) }
    }

    fun sendTo(broker: RolloutBroker): List<Delivery> {
        for (tick in 0 until RolloutPlan.ticks) {
            clock.waitUntil(tick * RolloutPlan.stepUs)
            for (partition in 0..3) {
                val offer = offer(4 * tick + partition + 1)
                broker.send(offer) { offset -> acknowledged(offer, offset) }
            }
        }
        clock.waitUntil(RolloutPlan.ticks * RolloutPlan.stepUs)
        broker.flush()
        return synchronized(this) {
            acks.values.sortedBy { it.offer.number }.also { RolloutPlan.verify(it, enabledUs, cutUs) }
        }
    }

    /** Prove a second, extended event queued behind C's blocked record, regardless of the blocked shape. */
    fun checkpoint(
        key: String,
        budgetUs: Long,
        broker: RolloutBroker,
        store: RolloutStore
    ): Map<String, Any> {
        val frozen = cut()
        val blocked = frozen.single { it.offer.input.id == key }
        val partition = blocked.offer.input.partition
        val retained = RolloutPlan.retained(frozen, blocked)
        // The sibling partition may have acknowledged first and fired the gate a few milliseconds earlier.
        check(blocked.ackUs + budgetUs <= cutUs + 2_000_000L)
        clock.waitUntil(blocked.ackUs + budgetUs)
        val committed = broker.commits()[partition]
        check(committed in 0..blocked.offset && broker.ends().input[partition] > retained.offset)
        check(store.absent(key, retained.offer.input.id))
        val atUs = clock.us()
        check(atUs - blocked.ackUs >= budgetUs)
        return mapOf("blocked" to blocked.offer.number, "retained" to retained.offer.number, "partition" to partition,
            "offset" to retained.offset, "committed" to committed, "ackUs" to retained.ackUs,
            "atUs" to atUs, "sqlAbsent" to true)
    }
}
