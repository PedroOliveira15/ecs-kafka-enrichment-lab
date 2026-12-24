package dev.pedro.network

import org.apache.kafka.clients.consumer.ConsumerRecord
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.kafka.annotation.KafkaListener
import org.springframework.stereotype.Component
import org.springframework.transaction.support.TransactionTemplate
import tools.jackson.databind.json.JsonMapper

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
        db.update(
            """INSERT INTO network_reading(event_id, device_id, latency_ms)
               VALUES (?, ?, ?) ON CONFLICT (event_id) DO NOTHING""",
            id, reading.deviceId(), reading.latencyMs()
        )
        val stored = db.queryForMap(
            "SELECT device_id, latency_ms, region FROM network_reading WHERE event_id = ?", id
        )
        require(stored["device_id"] == reading.deviceId() && stored["latency_ms"] == reading.latencyMs()) {
            "Event ID reused with different data"
        }
        if (stored["region"] != null) {
            metrics.replayed.increment()
            return
        }

        // The lookup is read-only and can be retried without holding a database connection.
        val site = try {
            directory.lookup(reading.deviceId())
        } catch (failure: Exception) {
            metrics.lookupFailures.increment()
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
