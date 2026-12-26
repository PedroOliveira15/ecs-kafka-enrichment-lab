package dev.pedro.network

import org.apache.kafka.clients.admin.Admin
import org.apache.kafka.clients.consumer.CloseOptions
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.clients.producer.RecordMetadata
import org.apache.kafka.common.GroupState
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.errors.GroupIdNotFoundException
import org.apache.kafka.common.serialization.ByteArrayDeserializer
import org.apache.kafka.common.serialization.StringDeserializer
import org.apache.kafka.common.serialization.StringSerializer
import java.time.Duration
import java.util.concurrent.ExecutionException
import java.util.concurrent.TimeUnit

internal typealias FailoverRecord = ConsumerRecord<String, ByteArray>
internal typealias FailoverAssignments = Map<String, List<Int>>

/** Manual output assignment keeps the observer out of the workers' input group. */
internal class FailoverKafka : AutoCloseable {
    private val group = "network-enrichment-v1"
    private val input = (0..3).map { TopicPartition("network.readings.v1", it) }
    private val output = TopicPartition("network.enriched.v1", 0)
    private val dlq = TopicPartition("network.failed.v1", 0)
    private val settings = mapOf<String, Any>(
        "bootstrap.servers" to "kafka:9092", "request.timeout.ms" to 5000, "default.api.timeout.ms" to 10000
    )
    private val admin = Admin.create(settings)
    private val producer = KafkaProducer(
        settings.minus("default.api.timeout.ms") + mapOf(
            "acks" to "all", "enable.idempotence" to true, "delivery.timeout.ms" to 15000, "max.block.ms" to 10000
        ), StringSerializer(), StringSerializer()
    )
    private val reader = KafkaConsumer(
        settings + mapOf("enable.auto.commit" to false, "auto.offset.reset" to "none"),
        StringDeserializer(), ByteArrayDeserializer()
    )
    private val sent = LongArray(input.size)
    private val acknowledged = mutableListOf<FailoverInput>()
    val workers = setOf("worker-a", "worker-b")

    fun digest(): String = FailoverWorkload.digest(acknowledged)

    override fun close() {
        val timeout = Duration.ofSeconds(5)
        reader.close(CloseOptions.timeout(timeout))
        producer.close(timeout)
        admin.close(timeout)
    }

    fun start() {
        val all = input + output + dlq
        for ((topic, partitions) in all.groupBy { it.topic() }) {
            check(reader.partitionsFor(topic).size == partitions.size)
        }
        check(reader.endOffsets(all).values.all { it == 0L })
        reader.assign(listOf(output))
        reader.seek(output, 0L)
    }

    fun owners(required: Set<String>): FailoverAssignments = awaitFailover("owners", 80) {
        val description = try {
            admin.describeConsumerGroups(listOf(group)).describedGroups().getValue(group).get(10, TimeUnit.SECONDS)
        } catch (failure: ExecutionException) {
            if (failure.cause !is GroupIdNotFoundException) throw failure
            FailoverProbe.observed = "group=missing required=$required"
            return@awaitFailover null
        }
        val members = description.members()
        val assignments = members.associate { member ->
            val name = workers.single { member.clientId().startsWith(it) }
            val partitions = member.assignment().topicPartitions()
            check(partitions.all { it in input })
            name to partitions.map { it.partition() }.sorted()
        }
        FailoverProbe.observed = "state=${description.groupState()} assignments=$assignments"
        assignments.takeIf {
            description.groupState() == GroupState.STABLE && members.size == required.size &&
                it.keys == required && it.values.none { parts -> parts.isEmpty() } &&
                it.values.flatten().sorted() == input.indices.toList()
        }
    }

    fun send(wave: List<FailoverInput>): List<RecordMetadata> {
        FailoverProbe.stage = "input"
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30)
        val replies = wave.map { item ->
            check(System.nanoTime() < deadline)
            producer.send(ProducerRecord(input[item.partition].topic(), item.partition, item.id, item.body))
        }
        return replies.mapIndexed { index, reply ->
            val partition = wave[index].partition
            val ack = reply.get((deadline - System.nanoTime()).coerceAtLeast(0L), TimeUnit.NANOSECONDS)
            check(ack.partition() == partition && ack.offset() == sent[partition])
            sent[partition]++
            if (wave[index] != FailoverWorkload.warmup) acknowledged.add(wave[index])
            ack
        }
    }

    fun offsets(): List<Long> = awaitFailover("commits", 100) {
        val saved = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get(10, TimeUnit.SECONDS)
        val committed = input.map { saved[it]?.offset() ?: 0L }
        FailoverProbe.observed = "committed=$committed sent=${sent.toList()}"
        committed.takeIf { it == sent.toList() }
    }

    fun inputEnd(): List<Long> = reader.endOffsets(input).let { ends -> input.map { ends.getValue(it) } }
    fun outputEnd(): Long = reader.endOffsets(listOf(output)).getValue(output)
    fun failed(): Long = reader.endOffsets(listOf(dlq)).getValue(dlq)

    fun single(expected: FailoverInput, offset: Long): FailoverRecord =
        awaitFailover("output-$offset", 25) {
            val records = reader.poll(Duration.ofMillis(250))
            FailoverProbe.observed = "expectedOffset=$offset batch=${records.count()}"
            if (records.isEmpty) return@awaitFailover null
            records.single().also { check(it.offset() == offset && it.key() == expected.id) }
        }

    fun drain(first: FailoverRecord, end: Long, accept: (FailoverRecord) -> Unit) {
        FailoverProbe.stage = "inbox"
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60)
        accept(first)
        var next = first.offset() + 1
        while (next < end) {
            FailoverProbe.observed = "next=$next end=$end"
            check(System.nanoTime() < deadline)
            for (record in reader.poll(Duration.ofMillis(250))) {
                check(System.nanoTime() < deadline && record.offset() == next && next < end)
                accept(record)
                next++
            }
        }
    }
}
