package dev.pedro.network

import org.apache.kafka.clients.admin.Admin
import org.apache.kafka.clients.admin.OffsetSpec
import org.apache.kafka.clients.consumer.CloseOptions
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.common.KafkaFuture
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.serialization.ByteArrayDeserializer
import org.apache.kafka.common.serialization.StringDeserializer
import tools.jackson.databind.json.JsonMapper
import java.time.Duration
import java.util.Collections
import java.util.concurrent.ExecutionException
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicBoolean

/** One consumer thread owns the output cursor from the first warm-up through the last replay. */
internal class FailoverTrafficObserver(private val accept: (FailoverRecord) -> Boolean) {
    private val json = JsonMapper.builder().build()
    private val output = TopicPartition("network.enriched.v1", 0)
    private val records = Collections.synchronizedList(mutableListOf<FailoverRecord>())
    private val commits = mutableMapOf<String, Long>()
    @Volatile private var clock: FailoverTrafficClock? = null

    fun startStream(origin: FailoverTrafficClock) {
        clock = origin
    }

    fun record(index: Int): FailoverRecord? = records.getOrNull(index)

    fun observe(record: FailoverRecord) {
        check(record.topic() == output.topic() && record.partition() == output.partition())
        check(record.offset() == records.size.toLong())
        val input = FailoverTraffic.expected.getValue(record.key())
        val payload = json.readTree(record.value())
        check(payload.path("eventId").asString() == input.id && payload.path("deviceId").asString() == "ONT-07")
        check(payload.path("latencyMs").asInt() == input.latency)
        check(payload.path("status").asString() == Reading(input.id, "ONT-07", input.latency).status())
        check(payload.path("region").asString() == "MG" && payload.path("team").asString() == "NOC-SOUTH")
        // ReadingInbox.accept returns only after its independent PostgreSQL transaction commits.
        val effect = accept(record)
        val returned = clock?.us()
        if (effect) {
            check(commits.put(input.id, returned ?: -1L) == null)
        } else {
            check(input == FailoverTraffic.sentinel && input.id in commits)
        }
        records.add(record)
    }

    fun consume(copies: Int) {
        val reader = KafkaConsumer(
            mapOf(
                "bootstrap.servers" to "kafka:9092", "enable.auto.commit" to false, "auto.offset.reset" to "none",
                "request.timeout.ms" to 5000, "default.api.timeout.ms" to 10000
            ), StringDeserializer(), ByteArrayDeserializer()
        )
        try {
            reader.assign(listOf(output))
            reader.seek(output, 0L)
            val count = FailoverTraffic.expected.size + copies - 1
            while (records.size < count) {
                for (record in reader.poll(Duration.ofMillis(200))) {
                    if (Thread.currentThread().isInterrupted) throw InterruptedException()
                    check(records.size < count)
                    observe(record)
                }
            }
        } finally {
            // Kafka poll may restore the interrupt flag. Allow a bounded close even after cancellation.
            val interrupted = Thread.interrupted()
            try {
                reader.close(CloseOptions.timeout(Duration.ofSeconds(5)))
            } finally {
                if (interrupted) Thread.currentThread().interrupt()
            }
        }
    }

    /** Called only after the consumer future completes. Warm-up IDs are checked but excluded. */
    fun evidence(copies: Int): Map<String, Any> {
        val traffic = FailoverTraffic
        val sentinel = records.filter { it.key() == traffic.sentinel.id }
        check(sentinel.all { it.value().contentEquals(sentinel.first().value()) })
        val times = traffic.stream.map { input -> commits.getValue(input.id).also { check(it >= 0) } }
        return mapOf(
            "output" to traffic.counts(records.map { it.key() }, copies),
            "effects" to traffic.counts(commits.keys.toList()),
            "commitsUs" to times, "sentinelOffsets" to sentinel.map { it.offset() }, "samePayload" to true
        )
    }
}

/** Read the committed positions first. A later end offset cannot understate a concurrent commit. */
internal class FailoverTrafficSampler : AutoCloseable {
    private val admin = Admin.create(mapOf("bootstrap.servers" to "kafka:9092", "default.api.timeout.ms" to 5000,
        "request.timeout.ms" to 5000))
    private val input = (0..3).map { TopicPartition("network.readings.v1", it) }
    private val latest = input.associateWith { OffsetSpec.latest() }
    private val finishing = AtomicBoolean()

    data class Sample(val us: Long, val end: List<Long?>, val committed: List<Long?>) {
        fun row() = listOf(us, end, committed)
    }

    private fun <T> read(request: KafkaFuture<T>): T? = try {
        request.get(200, TimeUnit.MILLISECONDS)
    } catch (_: TimeoutException) {
        null
    } catch (_: ExecutionException) {
        null
    }

    fun collect(clock: FailoverTrafficClock): List<Sample> {
        val samples = mutableListOf<Sample>()
        var next = 0L
        while (true) {
            clock.waitUntil(next)
            val final = finishing.get()
            val offsets = read(admin.listConsumerGroupOffsets("network-enrichment-v1").partitionsToOffsetAndMetadata())
            val ends = read(admin.listOffsets(latest).all())
            val sample = Sample(clock.us(), input.map { ends?.get(it)?.offset() }, input.map { offsets?.get(it)?.offset() })
            samples.add(sample)
            if (final && sample.committed == FailoverTraffic.end && sample.end == sample.committed) return samples
            // Skip missed slots rather than filling a gap with an artificial burst of measurements.
            next = (sample.us / FailoverTraffic.tickUs + 1) * FailoverTraffic.tickUs
        }
    }

    fun finish() = finishing.set(true)
    override fun close() = admin.close(Duration.ofSeconds(5))
}
