package dev.pedro.rollout

import dev.pedro.network.RolloutPlan

/** A release decision uses acknowledgements and durable effects, never the name of the trial. */
internal object RolloutGate {
    const val budgetUs = 5_000_000L
    private const val windowUs = 6_000_000L
    private const val intervalUs = 100_000L

    data class Observation(val samples: List<LongArray>, val triggerUs: Long?)

    /** Ignore the tick already in flight when the probe opens its observation window. */
    fun firstEligible(watchUs: Long): Int {
        require(watchUs in 0 until (RolloutPlan.ticks - 1) * RolloutPlan.stepUs)
        return ((watchUs / RolloutPlan.stepUs).toInt() + 1) * 4 + 1
    }

    fun compatible(versions: Map<String, String>, owners: Map<String, List<Int>>) {
        check(versions == mapOf("worker-a" to "B", "worker-b" to "B"))
        check(owners.keys == versions.keys && owners.values.none { it.isEmpty() })
        check(owners.values.flatten().sorted() == listOf(0, 1, 2, 3))
    }

    /** An outstanding ACK can breach the budget even if no latency percentile is available yet. */
    fun observe(
        startUs: Long,
        us: () -> Long,
        oldestPendingUs: () -> Long,
        waitUntil: (Long) -> Unit
    ): Observation {
        val samples = mutableListOf<LongArray>()
        val endUs = startUs + windowUs
        var nextUs = startUs
        while (true) {
            waitUntil(nextUs)
            val age = oldestPendingUs()
            val at = us()
            // A stalled sampling thread must not turn missing evidence into a healthy result.
            check(at in nextUs..(nextUs + 1_000_000L) && age in 0L..at)
            samples.add(longArrayOf(at, age))
            if (age >= budgetUs) return Observation(samples, at)
            if (at >= endUs) return Observation(samples, null)
            nextUs = minOf(endUs, at + intervalUs)
        }
    }
}
