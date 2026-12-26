package dev.pedro.network

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import tools.jackson.databind.json.JsonMapper
import java.time.Duration
import java.util.concurrent.TimeUnit
import kotlin.system.exitProcess

internal fun <T : Any> awaitFailover(label: String, seconds: Long, checkState: () -> T?): T {
    FailoverProbe.stage = label
    FailoverProbe.observed = "-"
    val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds)
    do {
        checkState()?.let { return it }
        Thread.sleep(100)
    } while (System.nanoTime() < deadline)
    error("Timeout")
}

/** Runs only in the disposable lab, against the two test launchers and the real topics. */
object FailoverProbe {
    internal var stage = "startup"
    internal var observed = "-"
    private val json = JsonMapper.builder().build()

    @JvmStatic
    fun main(args: Array<String>) {
        try {
            check(System.getenv("SPRING_PROFILES_ACTIVE") == "local")
            val mode = checkNotNull(System.getenv("FAILOVER_MODE"))
            check(mode in setOf("control", "crash"))
            val config = HikariConfig().apply {
                jdbcUrl = "jdbc:postgresql://postgres:5432/telemetry?connectTimeout=5&socketTimeout=10"
                username = "telemetry"
                password = checkNotNull(System.getenv("SPRING_DATASOURCE_PASSWORD"))
                maximumPoolSize = 2
                connectionTimeout = 5000
            }
            val report = HikariDataSource(config).use { source ->
                FailoverKafka().use { broker -> run(mode, broker, FailoverStore(source)) }
            }
            println("FAILOVER_RESULT " + json.writeValueAsString(report))
        } catch (failure: Throwable) {
            // Never dump third-party messages, SQL parameters, records or exception stacks.
            val line = failure.stackTrace.firstOrNull { it.className.startsWith("dev.pedro.network.Failover") }
            val where = line?.let { "${it.fileName}#${it.lineNumber}" } ?: "-"
            println("FAILOVER_FAILURE stage=$stage $observed kind=${failure.javaClass.simpleName} at=$where")
            exitProcess(1)
        }
    }

    private fun run(mode: String, kafka: FailoverKafka, db: FailoverStore): Map<String, Any?> {
        val workload = FailoverWorkload
        kafka.start()
        val before = kafka.owners(kafka.workers)
        kafka.send(listOf(workload.warmup))
        db.publishedOnce(kafka.single(workload.warmup, 0))
        val start = kafka.offsets()
        check(start == listOf(1L, 0L, 0L, 0L) && start == kafka.inputEnd() && kafka.failed() == 0L)

        // Isolate the sentinel so no other measured ID can be in the acknowledged batch.
        kafka.send(listOf(workload.sentinel))
        val first = kafka.single(workload.sentinel, 1)
        validate(first)
        kafka.offsets()
        check(kafka.owners(kafka.workers) == before)
        val gate = if (mode == "crash") db.arm(first) else null
        if (gate == null) db.publishedOnce(first)

        // Sample the database clock on the first stable survivor assignment, independently of SQL recovery.
        val exit = gate?.let { db.exit(it) }
        val after = if (gate == null) before else kafka.owners(before.keys - gate.worker)
        val assignmentMs = exit?.let { Duration.between(it, db.now()).toMillis().also { ms -> check(ms > 0) } }

        // Prove takeover before any of these IDs can be replayed. Check both sides of this wave.
        val acks = kafka.send(workload.witnesses)
        kafka.offsets()
        db.verifyWitnesses()
        check(kafka.owners(after.keys) == after)
        val fresh = gate?.let {
            val partition = before.getValue(it.worker).first()
            val index = workload.witnesses.indexOfFirst { input -> input.partition == partition }
            val ack = acks[index]
            mapOf("eventId" to workload.witnesses[index].id, "partition" to ack.partition(), "offset" to ack.offset())
        }

        kafka.send(workload.remaining)
        kafka.offsets()
        val pending = db.pending()
        val publication = db.publication()
        val copies = if (gate == null) 1 else 2
        check(publication.attempts == copies.toLong())
        if (gate != null) {
            // A second 45-second lease must have begun no earlier than the first lease's natural expiry.
            check(publication.expires.minusSeconds(45) >= gate.expires)
            check(publication.published >= gate.expires && publication.published < publication.expires)
        }

        val end = kafka.outputEnd()
        check(end - first.offset() == workload.unique.size + copies - 1L)
        val evidence = consume(kafka, db, first, end, copies)
        val committed = kafka.offsets()
        val inputEnd = kafka.inputEnd()
        val lag = inputEnd.zip(committed) { high, next -> high - next }
        val failed = kafka.failed()
        check(lag.all { it == 0L } && failed == 0L && end == kafka.outputEnd())
        check(kafka.owners(after.keys) == after)
        return evidence + mapOf(
            "mode" to mode, "seed" to workload.seed, "workloadSha256" to kafka.digest(),
            "before" to before, "after" to after, "inputStart" to start, "inputEnd" to inputEnd,
            "committed" to committed, "lag" to lag, "pending" to pending, "dlq" to failed,
            "sentinelAttempts" to publication.attempts, "fresh" to fresh,
            "barrier" to gate?.let {
                mapOf("worker" to it.worker, "eventId" to first.key(), "attempt" to it.attempt,
                    "partition" to first.partition(), "offset" to first.offset(), "leaseMs" to it.leaseMs,
                    "unpublished" to true)
            },
            "leaseAtExitMs" to gate?.let { Duration.between(exit, it.expires).toMillis().also { ms -> check(ms > 0) } },
            "assignmentMs" to assignmentMs,
            "publishedMs" to exit?.let { Duration.between(it, publication.published).toMillis() }
        )
    }

    private fun consume(
        kafka: FailoverKafka, db: FailoverStore, first: FailoverRecord, end: Long, copies: Int
    ): Map<String, Any> {
        val workload = FailoverWorkload
        val records = mutableListOf<FailoverRecord>()
        val effects = mutableListOf<String>()
        kafka.drain(first, end) { record ->
            validate(record)
            if (db.inbox.accept(record)) effects.add(record.key())
            records.add(record)
        }
        stage = "reconcile"
        val receipts = db.receipts()
        val keys = records.map { it.key() }
        val counter = db.counter()
        val unexpected = (keys + receipts + effects).count { it !in workload.expected }
        observed = "records=${keys.size} receipts=${receipts.size} effects=${effects.size} counter=$counter unexpected=$unexpected"
        check(unexpected == 0 && counter == workload.unique.size.toLong())
        val groups = records.groupBy { it.key() }
        val same = groups.values.all { group -> group.all { it.value().contentEquals(group.first().value()) } }
        check(same)
        return mapOf(
            "output" to workload.counts(keys, copies), "receipts" to workload.counts(receipts),
            "effects" to workload.counts(effects), "counter" to counter, "unexpected" to unexpected,
            "sentinelOffsets" to groups.getValue(workload.sentinel.id).map { it.offset() }, "samePayload" to same
        )
    }

    private fun validate(record: FailoverRecord) {
        val expected = FailoverWorkload.expected.getValue(record.key())
        val node = json.readTree(record.value())
        check(node.path("eventId").asString() == expected.id && node.path("deviceId").asString() == "ONT-07")
        check(node.path("latencyMs").asInt() == expected.latency && node.path("status").asString() == "HEALTHY")
        check(node.path("region").asString() == "MG" && node.path("team").asString() == "NOC-SOUTH")
    }
}
