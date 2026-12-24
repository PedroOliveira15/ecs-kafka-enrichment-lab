package dev.pedro.network

import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.stereotype.Repository
import java.time.Duration

data class Lease(val eventId: String, val body: String, val attempt: Long)

interface OutboxStore {
    fun claim(limit: Int): List<Lease>
    fun confirm(acknowledged: List<Lease>): List<Duration>
}

@Repository
open class JdbcOutboxStore(private val db: JdbcTemplate) : OutboxStore {
    // Each statement commits on its own. No connection or row lock spans a Kafka call.
    override fun claim(limit: Int): List<Lease> = db.query(
        """UPDATE event_outbox SET available_at = now() + interval '45 seconds',
                   attempts = attempts + 1
           FROM (
               SELECT event_id FROM event_outbox
               WHERE published_at IS NULL AND available_at <= now()
               ORDER BY available_at, event_id
               LIMIT ? FOR UPDATE SKIP LOCKED
           ) ready
           WHERE event_outbox.event_id = ready.event_id
           RETURNING event_outbox.event_id, payload::text, attempts""",
        { row, _ -> Lease(row.getString(1), row.getString(2), row.getLong(3)) },
        limit
    )

    override fun confirm(acknowledged: List<Lease>): List<Duration> {
        if (acknowledged.isEmpty()) return emptyList()

        // Only placeholders depend on batch length. Both identifiers and attempts are bound.
        val values = acknowledged.joinToString(",") { "(?, ?)" }
        val args = acknowledged.flatMap { listOf<Any>(it.eventId, it.attempt) }.toTypedArray()
        return db.query(
            """UPDATE event_outbox AS o SET published_at = now()
               FROM (VALUES $values) AS ack(event_id, attempt)
               WHERE o.event_id = ack.event_id AND o.attempts = ack.attempt
                 AND o.published_at IS NULL AND o.available_at > now()
               RETURNING GREATEST(0, EXTRACT(EPOCH FROM (published_at - created_at)) * 1000000)::bigint""",
            { row, _ -> Duration.ofNanos(row.getLong(1) * 1000) },
            *args
        )
    }
}
