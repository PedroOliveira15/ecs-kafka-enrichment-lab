package dev.pedro.network

import org.apache.kafka.clients.admin.Admin
import org.apache.kafka.clients.admin.OffsetSpec
import org.apache.kafka.clients.consumer.CloseOptions
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.GroupState
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.errors.GroupIdNotFoundException
import org.apache.kafka.common.serialization.ByteArrayDeserializer
import org.apache.kafka.common.serialization.StringDeserializer
import org.apache.kafka.common.serialization.StringSerializer
import tools.jackson.databind.json.JsonMapper
import java.time.Duration
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.ExecutionException
import java.util.concurrent.TimeUnit

/** Manual assignment is independent of the worker group, including while it rebalances. */
internal class RolloutInbox(private val accept: (FailoverRecord) -> Boolean, private val now: () -> Long) {
    private val json = JsonMapper.builder().build()
    val commits = ConcurrentHashMap<String, Long>()
    val outputs = CopyOnWriteArrayList<String>()
    val pointers = CopyOnWriteArrayList<String>()

    fun observe(record: FailoverRecord) {
        check(record.partition() == 0)
        if (record.topic() == "network.failed.v1") {
            check(record.offset() == pointers.size.toLong())
            val pointer = RolloutPlan.rejected[pointers.size]
            check(record.key() == pointer && record.value().contentEquals(pointer.toByteArray()))
            pointers.add(pointer)
            return
        }
        check(record.topic() == "network.enriched.v1" && record.offset() == outputs.size.toLong())
        val input = RolloutPlan.expected.getValue(record.key())
        val body = json.readTree(record.value())
        check(body.size() == 6 && body.path("eventId").asString() == input.id)
        check(body.path("deviceId").asString() == "ONT-07" && body.path("latencyMs").asInt() == input.latency)
        check(body.path("region").asString() == "MG" && body.path("team").asString() == "NOC-SOUTH")
        // ReadingInbox also enforces field types, status and byte limits. Its return follows the SQL commit.
        if (accept(record)) {
            check(commits.putIfAbsent(input.id, now()) == null)
        } else {
            check(commits.containsKey(input.id))
        }
        outputs.add(input.id)
    }
}

internal class RolloutBroker : AutoCloseable {
    private val group = "network-enrichment-v1"
    private val input = List(4) { TopicPartition("network.readings.v1", it) }
    private val output = TopicPartition("network.enriched.v1", 0)
    private val failed = TopicPartition("network.failed.v1", 0)
    private val settings = mapOf<String, Any>(
        "bootstrap.servers" to "kafka:9092", "request.timeout.ms" to 5000, "default.api.timeout.ms" to 10000
    )
    private val admin = Admin.create(settings)
    private val producer = KafkaProducer(
        settings.minus("default.api.timeout.ms") + mapOf("acks" to "all", "enable.idempotence" to true,
            "delivery.timeout.ms" to 15000, "max.block.ms" to 5000),
        StringSerializer(), StringSerializer()
    )

    data class Ends(val input: List<Long>, val output: Long, val failed: Long)

    fun ends(): Ends {
        val all = input + output + failed
        val ends = admin.listOffsets(all.associateWith { OffsetSpec.latest() }).all().get(10, TimeUnit.SECONDS)
        return Ends(input.map { ends.getValue(it).offset() }, ends.getValue(output).offset(),
            ends.getValue(failed).offset())
    }

    fun preflight() {
        (input + output + failed).groupBy { it.topic() }.forEach { (topic, partitions) ->
            check(producer.partitionsFor(topic).size == partitions.size)
        }
        check(ends() == Ends(List(4) { 0L }, 0L, 0L))
    }

    fun owners(required: Set<String>): FailoverAssignments = awaitFailover("rollout-owners", 80) {
        val info = try {
            admin.describeConsumerGroups(listOf(group)).describedGroups().getValue(group).get(10, TimeUnit.SECONDS)
        } catch (failure: ExecutionException) {
            if (failure.cause is GroupIdNotFoundException) return@awaitFailover null
            throw failure
        }
        if (info.groupState() != GroupState.STABLE || info.members().size != required.size) return@awaitFailover null
        val owners = mutableMapOf<String, List<Int>>()
        for (member in info.members()) {
            val slot = required.singleOrNull { member.clientId().startsWith(it) } ?: return@awaitFailover null
            val assigned = member.assignment().topicPartitions()
            if (assigned.isEmpty() || !input.containsAll(assigned) || slot in owners) return@awaitFailover null
            owners[slot] = assigned.map { it.partition() }.sorted()
        }
        owners.takeIf { it.values.flatten().sorted() == input.indices.toList() }
    }

    fun commits(): List<Long> {
        val offsets = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get(10, TimeUnit.SECONDS)
        return input.map { offsets[it]?.offset() ?: -1L }
    }

    fun isolated(input: FailoverInput, body: String, offset: Long) {
        val ack = producer.send(ProducerRecord("network.readings.v1", input.partition, input.id, body))
            .get(20, TimeUnit.SECONDS)
        check(ack.partition() == input.partition && ack.offset() == offset)
    }

    /** Sending stays independent of the downstream cursor and of earlier acknowledgments. */
    fun send(offer: RolloutPlan.Offer, acknowledged: (Long) -> Unit) {
        val input = offer.input
        producer.send(ProducerRecord("network.readings.v1", input.partition, input.id, offer.body)) { ack, error ->
            if (error == null && ack.partition() == input.partition) acknowledged(ack.offset())
        }
    }

    fun flush() = producer.flush()

    fun consume(inbox: RolloutInbox) {
        val reader = KafkaConsumer(
            settings + mapOf("enable.auto.commit" to false, "auto.offset.reset" to "none"),
            StringDeserializer(), ByteArrayDeserializer()
        )
        try {
            reader.assign(listOf(output, failed))
            reader.seek(output, 0L)
            reader.seek(failed, 0L)
            while (!Thread.currentThread().isInterrupted) {
                for (record in reader.poll(Duration.ofMillis(100))) inbox.observe(record)
            }
        } finally {
            val interrupted = Thread.interrupted()
            try {
                reader.close(CloseOptions.timeout(Duration.ofSeconds(5)))
            } finally {
                if (interrupted) Thread.currentThread().interrupt()
            }
        }
    }

    override fun close() {
        producer.close(Duration.ofSeconds(5))
        admin.close(Duration.ofSeconds(5))
    }
}
