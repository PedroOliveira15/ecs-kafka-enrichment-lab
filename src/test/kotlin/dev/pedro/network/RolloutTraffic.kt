package dev.pedro.network

import dev.pedro.network.RolloutPlan.Delivery
import java.time.Instant
import java.util.concurrent.Executors
import java.util.concurrent.Future
import java.util.concurrent.TimeUnit
import javax.sql.DataSource

/** One isolated round. The measured stream and its negative controls have disjoint offset ranges. */
internal class RolloutTraffic(source: DataSource) : AutoCloseable {
    private val broker = RolloutBroker()
    private val store = RolloutStore(source)
    private val tasks = Executors.newFixedThreadPool(2,
        Thread.ofPlatform().daemon().name("rollout-traffic-", 0).factory())
    @Volatile private var origin: FailoverTrafficClock? = null
    private val clock get() = checkNotNull(origin)
    private val inbox = RolloutInbox(ReadingInbox(source)::accept) { origin?.us() ?: -1L }
    private val observer = tasks.submit { broker.consume(inbox) }
    private lateinit var feed: RolloutFeed
    private lateinit var producer: Future<List<Delivery>>
    private var phase = 0

    fun owners(): FailoverAssignments = broker.owners(setOf("worker-a", "worker-b"))
    fun singleOwner(slot: String): FailoverAssignments = broker.owners(setOf(slot))

    fun warmup(name: String): Map<String, Any> {
        check(name == RolloutPlan.phases[phase])
        if (phase == 0) broker.preflight()
        val assignment = owners()
        val inputs = RolloutPlan.warmups.take((phase + 1) * 4)
        for (input in inputs.takeLast(4)) broker.isolated(input, input.body, phase.toLong())
        val ends = settle(List(4) { phase + 1L }, inputs.size, 0)
        store.verify(inputs.associate { it.id to null }, phase > 0)
        check(owners() == assignment)
        phase++
        return mapOf("phase" to name, "inputEnd" to ends.input, "receipts" to store.receipts().size, "dlq" to ends.failed)
    }

    fun start() {
        check(origin == null && phase == RolloutPlan.phases.size)
        origin = FailoverTrafficClock()
        feed = RolloutFeed(clock, inbox.commits)
        producer = tasks.submit<List<Delivery>> { feed.sendTo(broker) }
    }

    fun waitUntil(us: Long) = clock.waitUntil(us)
    fun us() = clock.us()
    fun enable() = feed.enable()
    fun disable() = feed.disable()
    fun requireHealthyWindow(budgetUs: Long) {
        healthy()
        feed.sample().requireHealthy(budgetUs, store::backlog)
    }

    fun oldestPendingUs(): Long {
        healthy()
        return feed.sample().ageUs
    }

    fun checkpoint(
        blockedKey: String, budgetUs: Long, watchUs: Long, triggerUs: Long, candidatePartitions: List<Int>
    ) = feed.checkpoint(blockedKey, budgetUs, watchUs, triggerUs, candidatePartitions, broker, store)

    /** Use the actual last commit time, even if the survivor caught up before the replacement was ready. */
    fun drain(): Long {
        val accepted = feed.cut()
        return awaitFailover("rollout-drain", 65) {
            healthy()
            val effects = accepted.mapNotNull { inbox.commits[it.offer.input.id] }
            if (effects.size != accepted.size) null else maxOf(feed.cutUs, effects.max())
        }
    }

    fun finish(budgetUs: Long): Map<String, Any> {
        val ordered = producer.get(80, TimeUnit.SECONDS)
        val count = RolloutPlan.expected.size
        val ends = settle(RolloutPlan.end, count, 0)
        val committed = broker.commits()
        check(committed == ends.input)
        val expected = RolloutPlan.warmups.associate { it.id to null } +
            ordered.associate { it.offer.input.id to it.offer.observed }
        val observed = store.verify(expected, true)
        val outputs = RolloutPlan.counts(inbox.outputs, allowRedelivery = true)
        val warm = RolloutPlan.warmups.size
        val receipts = RolloutPlan.counts(store.receipts())
        check(RolloutPlan.counts(inbox.commits.keys) == receipts)
        val results = RolloutPlan.timings(ordered, inbox.commits, budgetUs) + mapOf(
            "missing" to count - inbox.commits.size, "inputEnd" to ends.input, "committed" to committed,
            "lag" to ends.input.zip(committed) { high, low -> high - low }, "pending" to store.pending(),
            "dlq" to ends.failed, "counter" to store.counter() - RolloutPlan.warmups.size,
            "effects" to receipts.drop(warm), "outputs" to outputs.drop(warm),
            "outputEnd" to ends.output, "warmupOutputs" to outputs.take(warm),
            "payloadChecks" to observed.size, "observedAtChecks" to RolloutPlan.stream.joinToString("") {
                if (observed.getValue(it.id) == null) "0" else "1"
            },
            "drainCutUs" to feed.cutUs, "drainCount" to feed.cut().size
        )
        return results + postRollback(ordered, expected, ends.output)
    }

    private fun postRollback(ordered: List<Delivery>, expected: Map<String, Instant?>, output: Long): Map<String, Any> {
        val first = ordered.first { it.offer.input.partition == 0 && it.offer.observed != null }.offer
        val legacy = RolloutPlan.warmups.first()
        val changed = checkNotNull(first.observed).plusSeconds(45)
        var next = RolloutPlan.end[0]
        broker.isolated(first.input, first.body, next++)
        broker.isolated(first.input, RolloutPlan.extend(first.input, changed), next++)
        broker.isolated(legacy, RolloutPlan.extend(legacy, changed), next++)
        fun target() = listOf(next) + RolloutPlan.end.drop(1)
        check(settle(target(), expected.size, 0).output == output)
        store.verify(expected, true)

        // All three bad inputs must yield exactly their own replay pointers without exposing the payload.
        val invalid = FailoverInput("invalid", 0, 10)
        broker.isolated(invalid, invalid.body.dropLast(1) + ""","observedAt":null}""", next++)
        broker.isolated(invalid, invalid.body.dropLast(1) + ""","extra":1}""", next++)
        broker.isolated(first.input, first.input.copy(latency = 999).body, next++)
        val final = settle(target(), expected.size, RolloutPlan.rejected.size)
        check(final.output == output && inbox.pointers == RolloutPlan.rejected)
        store.verify(expected, true)
        return mapOf(
            "replay" to mapOf("extended" to first.number, "legacy" to legacy.id, "inputs" to 3,
                "observationsPreserved" to true),
            "negative" to mapOf("pointers" to inbox.pointers.toList(), "committed" to broker.commits(),
                "dlq" to final.failed)
        )
    }

    private fun healthy() {
        if (observer.isDone) {
            observer.get()
            error("Output observer terminated")
        }
        if (::producer.isInitialized && producer.isDone) producer.get()
    }

    private fun settle(target: List<Long>, count: Int, failures: Int): RolloutBroker.Ends =
        awaitFailover("rollout-checkpoint", 65) {
            healthy()
            val ends = broker.ends()
            check(ends.input == target && ends.failed <= failures)
            ends.takeIf {
                broker.commits() == target && inbox.commits.size == count && store.pending() == 0L &&
                    ends.output == inbox.outputs.size.toLong() && ends.failed == failures.toLong() &&
                    inbox.pointers.size == failures
            }
        }

    override fun close() {
        tasks.shutdownNow()
        try {
            check(tasks.awaitTermination(20, TimeUnit.SECONDS))
        } finally {
            broker.close()
        }
    }
}
