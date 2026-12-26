package dev.pedro.network

import org.apache.kafka.clients.consumer.ConsumerRecord
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.jdbc.datasource.DriverManagerDataSource
import java.time.Duration

/** The disposable test schema is reachable only from the private Compose network. */
internal class RecoveryFixture {
    private val source = DriverManagerDataSource(
        "jdbc:postgresql://postgres:5432/telemetry?connectTimeout=5&socketTimeout=10",
        "telemetry", checkNotNull(System.getenv("SPRING_DATASOURCE_PASSWORD"))
    )
    private val db = JdbcTemplate(source)
    val inbox = ReadingInbox(source)

    init {
        check(System.getenv("LAB_RECOVERY") == "1" && System.getenv("SPRING_PROFILES_ACTIVE") == "local")
        for (file in listOf("/inbox.sql", "/recovery.sql")) {
            db.execute(checkNotNull(javaClass.getResource(file)).readText())
        }
    }

    fun awaitRejectedConfirmation() {
        // The counter is nontransactional. DROP waits for the failed UPDATE to release its lock.
        await("the injected post-ack SQL failure") {
            db.queryForObject(
                "SELECT is_called AND last_value = 1 FROM rejected_confirmation",
                Boolean::class.javaObjectType
            ) == true
        }
        db.execute("DROP TRIGGER reject_confirmation ON event_outbox")
    }

    fun expireTestLease() {
        // Keep the worker's actual 45 s lease unchanged. Only this fixture's reservation is due.
        val released = db.update(
            """UPDATE event_outbox SET available_at = now()
               WHERE event_id = 'evt-recovery' AND attempts = 1 AND published_at IS NULL
                 AND available_at > now()"""
        )
        check(released == 1) { "Expected one live reservation after the rollback" }
    }

    fun awaitPublication() {
        await("the second publication marker") {
            db.queryForObject(
                """SELECT attempts = 2 AND published_at IS NOT NULL
                   FROM event_outbox WHERE event_id = 'evt-recovery'""",
                Boolean::class.javaObjectType
            ) == true
        }
    }

    fun allowCounterUpdates() = db.execute("DROP TRIGGER reject_effect ON reading_count")

    fun snapshot(): Snapshot = checkNotNull(db.queryForObject(
        """SELECT attempts, published_at IS NOT NULL AS published,
                  (SELECT count(*) FROM event_outbox WHERE published_at IS NULL) AS pending,
                  (SELECT count(*) FROM reading_inbox WHERE event_id = 'evt-recovery') AS receipts,
                  COALESCE((SELECT total FROM reading_count WHERE device_id = 'ONT-07'), 0) AS effects
           FROM event_outbox WHERE event_id = 'evt-recovery'"""
    ) { row, _ ->
        Snapshot(row.getLong("attempts"), row.getBoolean("published"), row.getLong("pending"),
            row.getLong("receipts"), row.getLong("effects"))
    })

    // Direct SQL integration controls. These messages never enter the Kafka trace.
    fun checkBusinessKey() {
        fun accept(id: String, latency: Int): Boolean {
            val body = """{"eventId":"$id","deviceId":"ONT-08","latencyMs":$latency,
                "status":"HEALTHY","team":"NOC-SOUTH","region":"MG"}"""
            return inbox.accept(ConsumerRecord("network.enriched.v1", 0, 0L, id, body.toByteArray()))
        }

        check(accept("control-a", 100))
        check(accept("control-b", 100))
        try {
            accept("control-a", 101)
            error("The same event ID was accepted with a different reading")
        } catch (_: ReadingInbox.Conflict) {
            // A valid payload with an occupied ID must not overwrite the original.
        }
        check(!accept("control-a", 100)) { "Conflicting replay replaced the original" }
        check(db.queryForObject("SELECT total FROM reading_count WHERE device_id = 'ONT-08'",
            Long::class.javaObjectType) == 2L) { "Expected both distinct readings to count exactly once" }
        println("PASS | Inbox controls | 2 distinct IDs counted | conflicting ID rejected")
    }

    private fun await(label: String, condition: () -> Boolean) {
        val started = System.nanoTime()
        while (!condition()) {
            check(System.nanoTime() - started < Duration.ofSeconds(15).toNanos()) { "Timed out waiting for $label" }
            Thread.sleep(100)
        }
    }
}

internal data class Snapshot(
    val attempts: Long, val published: Boolean, val pending: Long, val receipts: Long, val effects: Long
)
