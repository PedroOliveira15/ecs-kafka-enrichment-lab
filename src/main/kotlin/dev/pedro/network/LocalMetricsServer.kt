package dev.pedro.network

import com.sun.net.httpserver.HttpExchange
import com.sun.net.httpserver.HttpServer
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry
import org.springframework.jdbc.core.JdbcTemplate
import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets
import java.time.Duration
import java.util.concurrent.atomic.AtomicLong
import javax.sql.DataSource

/** Private Compose listener. No management operations, payloads or arbitrary queries. */
class LocalMetricsServer(
    private val registry: PrometheusMeterRegistry,
    source: DataSource
) : AutoCloseable {
    private val db = JdbcTemplate(source).apply { queryTimeout = 2 }
    private val pending = AtomicLong()
    private val oldest = AtomicLong()
    private val healthy = AtomicLong()
    private var refreshedAt: Long? = null

    // The default JDK executor serializes scrapes. The worker scheduler never runs a metrics query.
    private val server = HttpServer.create(InetSocketAddress(9400), 8)

    init {
        registry.gauge("lab.outbox.pending", pending)
        registry.gauge("lab.outbox.oldest.seconds", oldest) { it.get() / 1000.0 }
        registry.gauge("lab.outbox.snapshot.up", healthy)
        server.createContext("/metrics") { exchange -> exchange.use { serve(it) } }
        server.start()
    }

    private fun serve(exchange: HttpExchange) {
        if (exchange.requestURI.toString() != "/metrics") {
            exchange.sendResponseHeaders(404, -1)
            return
        }
        if (exchange.requestMethod != "GET") {
            exchange.responseHeaders.set("Allow", "GET")
            exchange.sendResponseHeaders(405, -1)
            return
        }
        refreshBacklog()
        val bytes = registry.scrape().toByteArray(StandardCharsets.UTF_8)
        exchange.responseHeaders.set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
        exchange.sendResponseHeaders(200, bytes.size.toLong())
        exchange.responseBody.write(bytes)
    }

    private fun refreshBacklog() {
        val now = System.nanoTime()
        if (refreshedAt?.let { now - it < Duration.ofSeconds(5).toNanos() } == true) return
        refreshedAt = now
        try {
            // Bound the sample even when a broken sink leaves a very large backlog.
            val sample = db.queryForMap(
                """SELECT count(*) AS depth,
                          GREATEST(0, EXTRACT(EPOCH FROM (now() - min(created_at))) * 1000)::bigint AS age
                   FROM (SELECT created_at FROM event_outbox WHERE published_at IS NULL
                         ORDER BY created_at LIMIT 10001) pending"""
            )
            pending.set(sample["depth"] as Long)
            oldest.set(sample["age"] as Long)
            healthy.set(1)
        } catch (_: org.springframework.dao.DataAccessException) {
            // Preserve the last sample and expose its invalidity, even while PostgreSQL is down.
            healthy.set(0)
        }
    }

    override fun close() = server.stop(0)
}
