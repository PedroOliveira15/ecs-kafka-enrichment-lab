package dev.pedro.network

import org.springframework.jdbc.core.JdbcTemplate
import java.sql.Timestamp
import java.time.Duration
import java.time.Instant
import javax.sql.DataSource

internal data class FailoverGate(val worker: String, val attempt: Int, val ready: Instant, val expires: Instant) {
    val leaseMs = Duration.between(ready, expires).toMillis()
}

internal data class FailoverPublication(val attempts: Long, val published: Instant, val expires: Instant)

internal class FailoverStore(source: DataSource) {
    private val db = JdbcTemplate(source).apply { queryTimeout = 5 }
    val inbox = ReadingInbox(source)

    fun now(): Instant = checkNotNull(db.queryForObject("SELECT clock_timestamp()", Timestamp::class.java)).toInstant()

    private fun describe(record: FailoverRecord) {
        val flags = db.queryForMap(
            """SELECT attempts, published_at IS NOT NULL AS published, available_at > clock_timestamp() AS live,
                      EXISTS (SELECT 1 FROM failover_gate WHERE event_id = o.event_id) AS reached
               FROM event_outbox o WHERE event_id = ?""", record.key()
        )
        FailoverProbe.observed = "partition=${record.partition()} offset=${record.offset()} sql=$flags"
    }

    fun publishedOnce(record: FailoverRecord) {
        awaitFailover("published-once", 15) {
            db.queryForObject(
                """SELECT published_at IS NOT NULL AND attempts = 1 AND payload::text = ?
                   FROM event_outbox WHERE event_id = ?""",
                Boolean::class.javaObjectType, record.value().decodeToString(), record.key()
            )?.takeIf { it }.also { if (it == null) describe(record) }
        }
        check(db.queryForObject("SELECT count(*) FROM failover_gate", Int::class.javaObjectType) == 0)
    }

    // Authorize a kill only after the exact Kafka bytes match a live, unconfirmed first attempt.
    // Save the first expiry here. The next claim overwrites available_at in the outbox.
    fun arm(record: FailoverRecord): FailoverGate = awaitFailover("ack-barrier", 15) {
        db.query(
            """UPDATE failover_gate g SET ready_at = clock_timestamp()
               FROM event_outbox o
               WHERE g.ready_at IS NULL AND g.killed_at IS NULL AND g.event_id = ?
                 AND g.attempt = 1 AND o.attempts = g.attempt AND o.event_id = g.event_id
                 AND o.payload::text = ? AND o.published_at IS NULL AND o.available_at > clock_timestamp()
               RETURNING g.worker, g.attempt, g.ready_at, o.available_at""",
            { row, _ ->
                FailoverGate(row.getString(1), row.getInt(2), row.getTimestamp(3).toInstant(),
                    row.getTimestamp(4).toInstant()).also { check(it.leaseMs in 1..45000) }
            }, record.key(), record.value().decodeToString()
        ).singleOrNull().also { if (it == null) describe(record) }
    }

    fun exit(gate: FailoverGate): Instant = awaitFailover("worker-exit", 30) {
        FailoverProbe.observed = "worker=${gate.worker} leaseMs=${gate.leaseMs}"
        db.query(
            "SELECT killed_at FROM failover_gate WHERE worker = ? AND killed_at IS NOT NULL",
            { row, _ -> row.getTimestamp(1).toInstant() }, gate.worker
        ).singleOrNull()?.also { check(it >= gate.ready && it < gate.expires) }
    }

    fun verifyWitnesses() {
        val found = db.queryForList(
            """SELECT event_id FROM network_reading
               WHERE region = 'MG' AND team = 'NOC-SOUTH' AND device_id = 'ONT-07'""", String::class.java
        ).requireNoNulls()
        val sent = listOf(FailoverWorkload.warmup, FailoverWorkload.sentinel) + FailoverWorkload.witnesses
        check(found.toSet() == sent.map { it.id }.toSet())
    }

    fun pending(): Long = awaitFailover("outbox", 90) {
        val state = db.queryForMap(
            """SELECT count(*) AS total, count(*) FILTER (WHERE published_at IS NULL) AS pending
               FROM event_outbox WHERE event_id <> ?""", FailoverWorkload.warmup.id
        )
        val pending = state.getValue("pending") as Long
        val total = state.getValue("total") as Long
        FailoverProbe.observed = "rows=$total pending=$pending"
        pending.takeIf { total == FailoverWorkload.unique.size.toLong() && pending == 0L }
    }

    fun publication(): FailoverPublication = checkNotNull(db.queryForObject(
        "SELECT attempts, published_at, available_at FROM event_outbox WHERE event_id = ?",
        { row, _ ->
            FailoverPublication(row.getLong(1), row.getTimestamp(2).toInstant(), row.getTimestamp(3).toInstant())
        },
        FailoverWorkload.sentinel.id
    ))

    fun receipts(): List<String> =
        db.queryForList("SELECT event_id FROM reading_inbox", String::class.java).requireNoNulls()

    fun counter(): Long = checkNotNull(db.queryForObject(
        "SELECT total FROM reading_count WHERE device_id = 'ONT-07' AND (SELECT count(*) FROM reading_count) = 1",
        Long::class.javaObjectType
    ))
}
