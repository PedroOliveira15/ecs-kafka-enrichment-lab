package dev.pedro.network

import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.scheduling.annotation.Scheduled
import org.springframework.stereotype.Component
import java.util.concurrent.TimeUnit

@Component
class OutboxPublisher(
    private val db: JdbcTemplate,
    private val kafka: KafkaTemplate<String, String>
) {
    @Scheduled(fixedDelay = 500)
    fun publishOne() {
        // A short, atomic lease avoids holding SQL locks during broker I/O.
        val row = db.queryForList(
            """UPDATE event_outbox SET available_at = now() + interval '45 seconds'
               WHERE event_id = (
                   SELECT event_id FROM event_outbox
                   WHERE published_at IS NULL AND available_at <= now()
                   ORDER BY available_at LIMIT 1 FOR UPDATE SKIP LOCKED
               )
               RETURNING event_id, payload::text AS body"""
        ).singleOrNull() ?: return
        val id = row["event_id"] as String
        kafka.send("network.enriched.v1", id, row["body"] as String).get(15, TimeUnit.SECONDS)
        // A crash after the broker ack can produce a replay. Consumers must deduplicate by eventId.
        db.update("UPDATE event_outbox SET published_at = now() WHERE event_id = ?", id)
    }
}
