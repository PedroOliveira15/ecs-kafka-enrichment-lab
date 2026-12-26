package dev.pedro.network

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import org.springframework.jdbc.core.JdbcTemplate
import tools.jackson.databind.json.JsonMapper
import java.sql.Timestamp
import java.time.Duration
import java.util.concurrent.ExecutionException
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import javax.sql.DataSource
import kotlin.system.exitProcess

/** A separate test-only scenario. All producer, observer and assignment timestamps share one JVM. */
object FailoverTrafficProbe {
    private var stage = "startup"
    private val traffic = FailoverTraffic

    @JvmStatic
    fun main(args: Array<String>) {
        try {
            check(System.getenv("SPRING_PROFILES_ACTIVE") == "local")
            val mode = checkNotNull(System.getenv("FAILOVER_MODE"))
            check(mode == "control" || mode == "crash")
            val config = HikariConfig().apply {
                jdbcUrl = "jdbc:postgresql://postgres:5432/telemetry?connectTimeout=5&socketTimeout=10"
                username = "telemetry"
                password = checkNotNull(System.getenv("SPRING_DATASOURCE_PASSWORD"))
                maximumPoolSize = 3
                connectionTimeout = 5000
            }
            val report = HikariDataSource(config).use { source ->
                FailoverKafka().use { kafka ->
                    FailoverTrafficFeed().use { feed ->
                        FailoverTrafficSampler().use { sampler ->
                            val tasks = Executors.newFixedThreadPool(4,
                                Thread.ofPlatform().daemon().name("traffic-task-", 0).factory())
                            try {
                                run(mode, source, kafka, feed, sampler, tasks)
                            } finally {
                                tasks.shutdownNow()
                                check(tasks.awaitTermination(20, TimeUnit.SECONDS))
                            }
                        }
                    }
                }
            }
            println("CONTINUOUS_RESULT " + JsonMapper.builder().build().writeValueAsString(report))
        } catch (failure: Throwable) {
            val cause = if (failure is ExecutionException) failure.cause ?: failure else failure
            val line = cause.stackTrace.firstOrNull { it.className.startsWith("dev.pedro.network.Failover") }
            val where = line?.let { "${it.fileName}#${it.lineNumber}" } ?: "-"
            println("CONTINUOUS_FAILURE stage=$stage kind=${cause.javaClass.simpleName} at=$where")
            exitProcess(1)
        }
    }

    private fun run(
        mode: String, source: DataSource, kafka: FailoverKafka, feed: FailoverTrafficFeed,
        sampler: FailoverTrafficSampler, tasks: ExecutorService
    ): Map<String, Any?> {
        val db = FailoverStore(source)
        val sql = JdbcTemplate(source).apply { queryTimeout = 5 }
        val observer = FailoverTrafficObserver(db.inbox::accept)
        val copies = if (mode == "crash") 2 else 1
        stage = "workers"
        kafka.start()
        val before = kafka.owners(kafka.workers)
        feed.prepare()
        val output = tasks.submit { observer.consume(copies) }

        fun isolated(input: FailoverInput, index: Int): FailoverRecord {
            kafka.send(listOf(input))
            return awaitFailover("isolated-$index", 25) {
                if (output.isDone) output.get()
                observer.record(index)?.also { check(it.key() == input.id) }
            }
        }

        // Keep the HTTP fixture's 503 and retry separate. All four initial effects must be durable.
        stage = "warmup"
        traffic.warmups.forEachIndexed { index, input -> db.publishedOnce(isolated(input, index)) }
        val baseline = db.counter()
        check(baseline == 4L && db.receipts().toSet() == traffic.warmups.map { it.id }.toSet())
        val start = kafka.offsets()
        check(start == traffic.start && kafka.inputEnd() == start && kafka.failed() == 0L)

        stage = "sentinel"
        val first = isolated(traffic.sentinel, traffic.warmups.size)
        check(kafka.offsets() == listOf(2L, 1L, 1L, 1L))
        check(kafka.owners(kafka.workers) == before)
        val gate = if (mode == "crash") db.arm(first) else null
        if (gate == null) db.publishedOnce(first)

        // The trigger is the return of the verified gate (or confirmed control sentinel).
        val originMs = System.currentTimeMillis()
        val clock = FailoverTrafficClock()
        observer.startStream(clock)
        val producer = tasks.submit<List<FailoverTraffic.Delivery>> { feed.run(clock) }
        val samples = tasks.submit<List<FailoverTrafficSampler.Sample>> { sampler.collect(clock) }
        val ownership = gate?.let {
            tasks.submit<Pair<FailoverAssignments, Long>> { kafka.owners(before.keys - it.worker) to clock.us() }
        }
        stage = "worker-exit"
        val exit = gate?.let { db.exit(it) }
        val exitUs = exit?.let { clock.us() }
        val requested = gate?.let {
            checkNotNull(sql.queryForObject("SELECT requested_at FROM failover_gate WHERE worker = ?",
                Timestamp::class.java, it.worker)).toInstant().also { at -> check(at >= it.ready && at <= exit!!) }
        }
        stage = "ownership"
        val takeover = ownership?.get(85, TimeUnit.SECONDS)
        val after = takeover?.first ?: before
        val takeoverUs = takeover?.second
        stage = "traffic"
        val sends = producer.get(115, TimeUnit.SECONDS)
        if (gate != null) {
            check(exitUs != null && takeoverUs != null)
            val fresh = sends.distinctBy { it.offer.number }
            for (p in 0..3) {
                check(fresh.any { it.partition == p && it.sendUs > exitUs && it.ackUs < takeoverUs })
                check(fresh.any { it.partition == p && it.sendUs > takeoverUs })
            }
        }
        stage = "inbox"
        output.get(60, TimeUnit.SECONDS)
        stage = "outbox"
        val pending = awaitFailover("traffic-outbox", 30) {
            sql.queryForObject("SELECT count(*) FROM event_outbox WHERE published_at IS NULL",
                Long::class.javaObjectType)?.takeIf { it == 0L }
        }
        stage = "final-offsets"
        sampler.finish()
        val series = samples.get(15, TimeUnit.SECONDS)
        val end = kafka.inputEnd()
        val committed = series.last().committed.requireNoNulls()
        val lag = end.zip(committed) { high, next -> high - next }
        val dlq = kafka.failed()
        check(end == traffic.end && lag.all { it == 0L } && dlq == 0L)
        check(kafka.outputEnd() == traffic.expected.size + copies - 1L)
        check(kafka.owners(after.keys) == after)

        stage = "reconcile"
        val counter = db.counter() - baseline
        check(counter == traffic.measured.size.toLong())
        val receipts = traffic.counts(db.receipts())
        val stored = sql.query(
            """SELECT r.event_id, i.payload = o.payload AND r.device_id = 'ONT-07'
                    AND r.latency_ms = (o.payload->>'latencyMs')::integer
                    AND r.region = 'MG' AND r.team = 'NOC-SOUTH' AS valid
               FROM network_reading r LEFT JOIN event_outbox o USING (event_id)
               LEFT JOIN reading_inbox i USING (event_id)""",
            { row, _ -> check(row.getBoolean("valid")); row.getString("event_id") }
        )
        check(traffic.counts(stored) == receipts)
        val publication = db.publication()
        check(publication.attempts == copies.toLong())
        if (gate != null) {
            check(publication.expires.minusSeconds(45) >= gate.expires)
            check(publication.published >= gate.expires && publication.published < publication.expires)
        }
        val digest = FailoverWorkload.digest(listOf(traffic.sentinel) + sends.map { it.offer.input })
        return observer.evidence(copies) + mapOf(
            "mode" to mode, "seed" to FailoverWorkload.seed, "workloadSha256" to digest,
            "before" to before, "after" to after, "inputStart" to start, "inputEnd" to end,
            "committed" to committed, "lag" to lag, "pending" to pending, "dlq" to dlq,
            "unexpected" to 0, "counter" to counter, "receipts" to receipts,
            "sentinelAttempts" to publication.attempts,
            "barrier" to gate?.let {
                mapOf("worker" to it.worker, "eventId" to first.key(), "attempt" to it.attempt,
                    "partition" to first.partition(), "offset" to first.offset(), "leaseMs" to it.leaseMs,
                    "unpublished" to true)
            },
            "requestedAfterReadyMs" to gate?.let { Duration.between(it.ready, requested).toMillis() },
            "exitAfterReadyMs" to gate?.let { Duration.between(it.ready, exit).toMillis() },
            "leaseAtExitMs" to gate?.let { Duration.between(exit, it.expires).toMillis().also { ms -> check(ms > 0) } },
            "publishedMs" to exit?.let { Duration.between(it, publication.published).toMillis() },
            // Only compare epoch times within the private Docker VM (Prometheus and Docker exit).
            "originMs" to originMs, "exitMs" to exit?.toEpochMilli(),
            "exitUs" to exitUs, "takeoverUs" to takeoverUs, "sends" to sends.map { it.row() },
            "samples" to series.map { it.row() }
        )
    }
}
