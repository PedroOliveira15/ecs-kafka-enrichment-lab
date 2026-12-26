package dev.pedro.network

import org.apache.kafka.clients.consumer.ConsumerRecord
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.jdbc.support.JdbcTransactionManager
import org.springframework.transaction.TransactionDefinition
import org.springframework.transaction.support.TransactionTemplate
import tools.jackson.core.JacksonException
import tools.jackson.databind.DeserializationFeature
import tools.jackson.databind.json.JsonMapper
import javax.sql.DataSource

/** Downstream example for network.enriched.v1. Commit the Kafka offset only after accept returns. */
class ReadingInbox(source: DataSource) {
    class Conflict : IllegalArgumentException("Event ID reused with different data")

    private val db = JdbcTemplate(source)
    private val transaction = TransactionTemplate(JdbcTransactionManager(source)).apply {
        // A successful return must mean the database commit has completed.
        propagationBehavior = TransactionDefinition.PROPAGATION_REQUIRES_NEW
    }
    private val json = JsonMapper.builder()
        .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
        .enable(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
        .build()

    /** True for a new effect, false for an identical replay. Invalid or conflicting records fail. */
    fun accept(record: ConsumerRecord<String, ByteArray>): Boolean {
        val bytes = record.value()
        require(bytes != null && bytes.size in 1..4096) { "Invalid enriched reading size" }
        val body = bytes.decodeToString(throwOnInvalidSequence = true)
        val reading = validate(record.key(), body)
        val id = reading.eventId()

        return checkNotNull(transaction.execute {
            val inserted = db.update(
                """INSERT INTO reading_inbox(event_id, payload) VALUES (?, CAST(? AS jsonb))
                   ON CONFLICT (event_id) DO NOTHING""",
                id, body
            )
            if (inserted == 0) {
                // Compare JSON values, so a different field order is still a replay.
                val same = db.queryForObject(
                    "SELECT payload = CAST(? AS jsonb) FROM reading_inbox WHERE event_id = ?",
                    Boolean::class.javaObjectType, body, id
                )
                if (same != true) throw Conflict()
                return@execute false
            }
            val changed = db.update(
                """INSERT INTO reading_count(device_id, total) VALUES (?, 1)
                   ON CONFLICT (device_id) DO UPDATE SET total = reading_count.total + 1""",
                reading.deviceId()
            )
            check(changed == 1) { "Reading counter was not updated" }
            true
        })
    }

    private fun validate(key: String?, body: String): Reading {
        val node = try {
            json.readTree(body)
        } catch (_: JacksonException) {
            throw IllegalArgumentException("Malformed enriched reading")
        }
        require(node.isObject && node.size() == 6 && node.path("latencyMs").isInt &&
            node.path("eventId").isString && node.path("deviceId").isString &&
            node.path("status").isString && node.path("team").isString && node.path("region").isString) {
            "Expected an enriched reading"
        }
        val device = node.path("deviceId").asString()
        val reading = Reading(node.path("eventId").asString(), device, node.path("latencyMs").asInt())
        require(key == reading.eventId() && device == reading.deviceId() &&
            node.path("status").asString() == reading.status()) { "Inconsistent enriched reading" }
        Site(node.path("region").asString(), node.path("team").asString())
        return reading
    }
}
