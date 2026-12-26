package dev.pedro.network

import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.serialization.ByteArrayDeserializer
import org.apache.kafka.common.serialization.StringDeserializer
import org.apache.kafka.common.serialization.StringSerializer
import org.springframework.dao.DataAccessException
import java.sql.SQLException
import java.time.Duration
import java.util.concurrent.TimeUnit

private typealias Reader = KafkaConsumer<String, ByteArray>
private typealias Message = ConsumerRecord<String, ByteArray>

/** Drives the packaged worker on the disposable network. No fault switch in the worker itself. */
object RecoveryProbe {
    private const val broker = "kafka:9092"
    private const val event = "evt-recovery"
    private val output = TopicPartition("network.enriched.v1", 0)
    private val pending = Snapshot(1, false, 1, 0, 0)
    private val published = Snapshot(2, true, 0, 0, 0)
    private val applied = published.copy(receipts = 1, effects = 1)

    @JvmStatic
    fun main(args: Array<String>) {
        val fixture = RecoveryFixture()
        val inbox = fixture.inbox
        report("stage", "offset", "log_end", "group_next", "attempts", "published", "pending", "receipts", "effects")

        // Start the downstream group immediately after the existing backlog test.
        val start = reader().use { observer ->
            val base = observer.end()
            observer.commitNext(base)
            observer.seek(output, base)
            sendOneReading()
            val first = observer.read(base)
            fixture.awaitRejectedConfirmation()
            observer.capture(fixture, "confirmation_rollback", first, base, pending)

            fixture.expireTestLease()
            val retry = observer.read(base + 1)
            check(first.value().contentEquals(retry.value())) { "The retry changed the payload" }
            fixture.awaitPublication()
            observer.capture(fixture, "republished", retry, base, published)
            base
        }

        // Simulate a failed consumer transaction. Neither the inbox nor the counter may survive.
        reader().use { consumer ->
            val record = consumer.read(start)
            try {
                inbox.accept(record)
                error("Missing counter failure")
            } catch (failure: DataAccessException) {
                if ((failure.mostSpecificCause as? SQLException)?.sqlState != "P7102") throw failure
            }
            consumer.capture(fixture, "effect_rollback", record, start, published)
        }

        fixture.allowCounterUpdates()
        reader().use { consumer ->
            val record = consumer.read(start)
            check(inbox.accept(record)) { "The rolled-back receipt blocked the retry" }
            // Close after the database commit, deliberately leaving the Kafka offset unchanged.
            consumer.capture(fixture, "effect_committed", record, start, applied)
        }

        // No seek on restart. Kafka must deliver the uncommitted offset again, then the second copy.
        reader().use { consumer ->
            for ((index, stage) in listOf("offset_replay", "publication_replay").withIndex()) {
                val record = consumer.read(start + index)
                check(!inbox.accept(record)) { "Replay applied another effect" }
                consumer.commitNext(record.offset() + 1)
                consumer.capture(fixture, stage, record, record.offset() + 1, applied)
            }
            check(consumer.end() == start + 2) { "Unexpected extra records" }
        }
        fixture.checkBusinessKey()
        check(fixture.snapshot() == applied) { "Control events changed the recovery result" }
    }

    private fun sendOneReading() {
        val settings = mapOf(
            "bootstrap.servers" to broker, "acks" to "all", "max.block.ms" to "10000",
            "request.timeout.ms" to "10000", "delivery.timeout.ms" to "15000"
        )
        KafkaProducer(settings, StringSerializer(), StringSerializer()).use { producer ->
            val body = """{"eventId":"evt-recovery","deviceId":"ont-07","latencyMs":325}"""
            val metadata = producer.send(ProducerRecord("network.readings.v1", 0, event, body))
                .get(20, TimeUnit.SECONDS)
            check(metadata.offset() == 3L) { "Expected a fresh lab after the three-input check" }
        }
    }

    private fun reader(): Reader {
        val settings = mapOf(
            "bootstrap.servers" to broker, "group.id" to "reading-inbox-recovery",
            "enable.auto.commit" to "false", "auto.offset.reset" to "none", "max.poll.records" to "1",
            "request.timeout.ms" to "10000", "default.api.timeout.ms" to "15000"
        )
        return KafkaConsumer(settings, StringDeserializer(), ByteArrayDeserializer()).apply {
            assign(listOf(output))
        }
    }

    private fun Reader.read(expected: Long): Message {
        val started = System.nanoTime()
        while (System.nanoTime() - started < Duration.ofSeconds(25).toNanos()) {
            val batch = poll(Duration.ofMillis(500))
            if (batch.isEmpty) continue
            val message = batch.single()
            check(message.offset() == expected && message.key() == event) { "Unexpected offset or event key" }
            return message
        }
        error("Timed out waiting for offset $expected")
    }

    private fun Reader.commitNext(next: Long) = commitSync(mapOf(output to OffsetAndMetadata(next)))
    private fun Reader.end() = endOffsets(listOf(output)).getValue(output)

    private fun Reader.capture(
        fixture: RecoveryFixture, stage: String, record: Message, expectedNext: Long, expected: Snapshot
    ) {
        val state = fixture.snapshot()
        val groupNext = committed(setOf(output)).getValue(output).offset()
        val logEnd = end()
        check(state == expected && groupNext == expectedNext) {
            "Unexpected recovery state at $stage, SQL $state, group offset $groupNext"
        }
        report(stage, record.offset(), logEnd, groupNext, state.attempts, state.published,
            state.pending, state.receipts, state.effects)
    }

    private fun report(vararg columns: Any) = println("RECOVERY\t" + columns.joinToString("\t"))
}
