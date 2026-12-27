package dev.pedro.network

import org.springframework.jdbc.core.JdbcTemplate
import java.time.Instant
import javax.sql.DataSource

/** Separate checks for source rows, receipts and the business counter catch substitutions as well as omissions. */
internal class RolloutStore(source: DataSource) {
    private val db = JdbcTemplate(source).apply { queryTimeout = 5 }

    fun absent(first: String, second: String): Boolean = db.queryForObject(
        """SELECT NOT EXISTS (SELECT FROM network_reading WHERE event_id IN (?, ?))
              AND NOT EXISTS (SELECT FROM reading_inbox WHERE event_id IN (?, ?))""",
        Boolean::class.javaObjectType, first, second, first, second
    ) == true

    /** Both diagnostic counts describe a single database snapshot. No payload or identifier is returned. */
    fun backlog(): Pair<Long, Long> = checkNotNull(db.queryForObject(
        """SELECT count(*), count(*) FILTER (WHERE available_at > now())
           FROM event_outbox WHERE published_at IS NULL""",
        { row, _ -> row.getLong(1) to row.getLong(2) }
    ))

    fun pending(): Long = checkNotNull(db.queryForObject(
        "SELECT count(*) FROM event_outbox WHERE published_at IS NULL", Long::class.javaObjectType
    ))

    fun receipts(): List<String> =
        db.queryForList("SELECT event_id FROM reading_inbox", String::class.java).requireNoNulls()

    fun counter(): Long = checkNotNull(db.queryForObject(
        "SELECT total FROM reading_count WHERE device_id = 'ONT-07' AND (SELECT count(*) FROM reading_count) = 1",
        Long::class.javaObjectType
    ))

    fun verify(expected: Map<String, Instant?>, migrated: Boolean): Map<String, Instant?> {
        val observations = if (migrated) "r.observed_at" else "NULL::timestamptz"
        val readings = db.query(
            """SELECT r.event_id, r.latency_ms, $observations AS observed,
                      r.device_id = 'ONT-07' AND r.team = 'NOC-SOUTH' AND r.region = 'MG'
                      AND o.published_at IS NOT NULL AND i.payload = o.payload AS consistent
               FROM network_reading r LEFT JOIN event_outbox o USING (event_id)
               LEFT JOIN reading_inbox i USING (event_id)""",
            { row, _ ->
                val id = row.getString("event_id")
                check(row.getBoolean("consistent"))
                check(row.getInt("latency_ms") == RolloutPlan.expected.getValue(id).latency)
                id to row.getTimestamp("observed")?.toInstant()
            }
        )
        val observed = readings.toMap()
        check(readings.size == expected.size && observed == expected)
        check(receipts().toSet() == expected.keys && counter() == expected.size.toLong())
        check(pending() == 0L)
        return observed
    }
}
