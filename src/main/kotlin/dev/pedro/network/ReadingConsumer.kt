package dev.pedro.network

import org.apache.kafka.clients.consumer.ConsumerRecord
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.kafka.annotation.KafkaListener
import org.springframework.stereotype.Component
import org.springframework.transaction.support.TransactionTemplate
import tools.jackson.databind.json.JsonMapper
import java.time.Instant
import java.time.OffsetDateTime
import java.time.ZoneOffset

@Component
class ReadingConsumer(
    private val db: JdbcTemplate,
    private val directory: DeviceDirectory,
    private val transaction: TransactionTemplate,
    private val metrics: WorkerMetrics
) {
    private val json = JsonMapper.builder().build()

    @KafkaListener(topics = ["network.readings.v1"])
    fun accept(record: ConsumerRecord<String, ByteArray>) {
        val reading = Reading.parse(record.value())
        val id = reading.eventId()
        val inserted = db.update(
            """INSERT INTO network_reading(event_id, device_id, latency_ms, observed_at)
               VALUES (?, ?, ?, ?) ON CONFLICT (event_id) DO NOTHING""",
            id, reading.deviceId(), reading.latencyMs(), reading.observedAt()?.atOffset(ZoneOffset.UTC)
        )
        if (inserted == 0) {
            val stored = checkNotNull(db.queryForObject(
                "SELECT device_id, latency_ms, observed_at, region FROM network_reading WHERE event_id = ?",
                { row, _ ->
                    StoredReading(
                        row.getString("device_id"), row.getInt("latency_ms"),
                        row.getObject("observed_at", OffsetDateTime::class.java)?.toInstant(),
                        row.getString("region") != null
                    )
                }, id
            ))
            stored.verifyReplay(reading, metrics)
            if (stored.enriched) {
                metrics.replayed.increment()
                return
            }
        }

        // The lookup is read-only and can be retried without holding a database connection.
        val site = try {
            directory.lookup(reading.deviceId())
        } catch (failure: Exception) {
            metrics.lookupFailed(failure)
            throw failure
        }
        val payload = json.writeValueAsString(mapOf(
            "eventId" to id, "deviceId" to reading.deviceId(), "status" to reading.status(),
            "latencyMs" to reading.latencyMs(), "team" to site.team, "region" to site.region
        ))
        transaction.executeWithoutResult {
            val changed = db.update(
                """UPDATE network_reading SET region = ?, team = ?
                   WHERE event_id = ? AND region IS NULL""",
                site.region, site.team, id
            )
            if (changed == 1) {
                db.update(
                    "INSERT INTO event_outbox(event_id, payload) VALUES (?, CAST(? AS jsonb))",
                    id, payload
                )
            }
        }
    }
}

internal class StoredReading(
    private val deviceId: String,
    private val latencyMs: Int,
    private val observedAt: Instant?,
    val enriched: Boolean
) {
    fun verifyReplay(reading: Reading, metrics: WorkerMetrics) {
        require(deviceId == reading.deviceId() && latencyMs == reading.latencyMs()) {
            "Event ID reused with different data"
        }
        // An older producer can omit the timestamp. Never overwrite the first value, including NULL.
        if (reading.observedAt() != null && reading.observedAt() != observedAt) {
            metrics.observationConflicts.increment()
        }
    }
}
