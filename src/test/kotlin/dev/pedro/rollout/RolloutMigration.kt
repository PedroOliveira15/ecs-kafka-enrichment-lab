package dev.pedro.rollout

import java.sql.SQLException
import javax.sql.DataSource

/** Exercise the actual migration against an occupied, populated v1 schema. */
internal fun exerciseMigration(source: DataSource): Map<String, Boolean> {
    val sql = checkNotNull(RolloutFleet::class.java.getResourceAsStream("/db/migration/V2__reading_observed_at.sql"))
        .bufferedReader().use { it.readText() }
    fun scalar(query: String) = source.connection.use { connection ->
        connection.createStatement().use { statement ->
            statement.queryTimeout = 5
            statement.executeQuery(query).use { row -> check(row.next()); row.getInt(1) }
        }
    }
    fun columns() = scalar(
        """SELECT count(*) FROM information_schema.columns
           WHERE table_schema = 'public' AND table_name = 'network_reading' AND column_name = 'observed_at'
           AND data_type = 'timestamp with time zone' AND is_nullable = 'YES' AND column_default IS NULL"""
    )
    fun applyMigration() = source.connection.use { connection ->
        check(connection.autoCommit)
        connection.createStatement().use { statement ->
            statement.queryTimeout = 7
            try {
                statement.execute(sql)
            } catch (ex: SQLException) {
                // The script opened an explicit transaction even though JDBC is in autocommit mode.
                statement.execute("ROLLBACK")
                throw ex
            }
        }
    }
    check(columns() == 0 && scalar("SELECT count(*) FROM network_reading") == 4)
    source.connection.use { blocker ->
        blocker.autoCommit = false
        try {
            blocker.createStatement().use { it.execute("LOCK TABLE network_reading IN ACCESS SHARE MODE") }
            val failure = runCatching { applyMigration() }.exceptionOrNull()
            check(failure is SQLException && failure.sqlState == "55P03")
        } finally {
            blocker.rollback()
        }
    }
    check(columns() == 0)
    repeat(2) {
        applyMigration()
        check(columns() == 1)
        check(scalar("SELECT count(*) FROM network_reading WHERE observed_at IS NULL") == 4)
    }
    return mapOf("populated" to true, "lockTimeout" to true, "idempotent" to true)
}
