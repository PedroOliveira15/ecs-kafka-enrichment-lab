package dev.pedro.network

import com.sun.net.httpserver.HttpExchange
import com.sun.net.httpserver.HttpServer
import org.apache.kafka.clients.admin.Admin
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsSpec
import org.apache.kafka.clients.admin.OffsetSpec
import org.apache.kafka.common.GroupState
import org.apache.kafka.common.TopicPartition
import java.net.InetSocketAddress
import java.time.Clock
import java.time.Duration
import java.util.concurrent.TimeUnit.MILLISECONDS

/** A local, read-only sidecar. No consumer joins the group and no worker or database needs to be reachable. */
object PartitionObserver {
    @JvmStatic
    fun main(args: Array<String>) {
        check(args.isEmpty() && System.getenv("SPRING_PROFILES_ACTIVE") == "local")
        val admin = Admin.create(mapOf(
            "bootstrap.servers" to "kafka:9092",
            "request.timeout.ms" to 1000,
            "default.api.timeout.ms" to 1000
        ))
        val server = try {
            start(InetSocketAddress("0.0.0.0", 9405), PartitionMetrics(GroupOffsets(admin)))
        } catch (failure: Exception) {
            admin.close(Duration.ZERO)
            throw failure
        }
        Runtime.getRuntime().addShutdownHook(Thread {
            server.stop(0)
            admin.close(Duration.ofSeconds(2))
        })
    }

    // The JDK default executor serializes requests. No background polling, target selection or cached samples.
    internal fun start(address: InetSocketAddress, metrics: PartitionMetrics): HttpServer =
        HttpServer.create(address, 4).apply {
            createContext("/metrics") { request -> request.use { serve(it, metrics) } }
            start()
        }

    private fun serve(request: HttpExchange, metrics: PartitionMetrics) {
        if (request.requestURI.toString() != "/metrics") {
            request.sendResponseHeaders(404, -1)
            return
        }
        if (request.requestMethod != "GET") {
            request.responseHeaders.set("Allow", "GET")
            request.sendResponseHeaders(405, -1)
            return
        }
        val bytes = metrics.scrape().toByteArray(Charsets.UTF_8)
        request.responseHeaders.set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
        request.responseHeaders.set("Cache-Control", "no-store")
        request.sendResponseHeaders(200, bytes.size.toLong())
        request.responseBody.write(bytes)
    }
}

private val partitions = 0..3

internal interface PartitionReader {
    fun committed(): List<Long?>
    fun ends(): List<Long?>
    fun assigned(): Set<Int>?
}

private class GroupOffsets(private val admin: Admin) : PartitionReader {
    private val group = "network-enrichment-v1"
    private val input = partitions.map { TopicPartition("network.readings.v1", it) }
    private val latest = input.associateWith { OffsetSpec.latest() }

    override fun committed(): List<Long?> {
        val spec = ListConsumerGroupOffsetsSpec().topicPartitions(input)
        val saved = admin.listConsumerGroupOffsets(mapOf(group to spec))
            .partitionsToOffsetAndMetadata(group).get(750, MILLISECONDS)
        return input.map { saved[it]?.offset() }
    }

    override fun ends(): List<Long?> {
        val ends = admin.listOffsets(latest).all().get(750, MILLISECONDS)
        return input.map { ends[it]?.offset() }
    }

    override fun assigned(): Set<Int>? {
        val result = admin.describeConsumerGroups(listOf(group)).describedGroups()
            .getValue(group).get(350, MILLISECONDS)
        // The broker can still list a dead member until its session expires. Ownership is not progress.
        if (result.groupState() == GroupState.EMPTY && result.members().isEmpty()) return emptySet()
        if (result.groupState() != GroupState.STABLE) return null
        val owners = result.members().flatMap { it.assignment().topicPartitions() }
        if (owners.any { it !in input } || owners.distinct().size != owners.size) return null
        return owners.map { it.partition() }.toSet()
    }
}

internal class PartitionMetrics(private val reader: PartitionReader, private val clock: Clock = Clock.systemUTC()) {
    private data class Position(val end: Long, val committed: Long)

    fun scrape(): String {
        val at = clock.instant().epochSecond
        val rows = read { positions() }
        // An assignment lookup may be unavailable during a rebalance. Keep the independent offset evidence.
        val assigned = if (rows == null) null else read { reader.assigned() }
        return buildString {
            appendLine("# TYPE lab_kafka_snapshot_up gauge")
            appendLine("lab_kafka_snapshot_up " + if (rows == null) "0" else "1")
            appendLine("# TYPE lab_kafka_sample_timestamp_seconds gauge")
            appendLine("lab_kafka_sample_timestamp_seconds $at")
            if (rows != null) {
                gauge("end_offset") { rows[it].end }
                gauge("committed_offset") { rows[it].committed }
                gauge("lag_records") { rows[it].end - rows[it].committed }
                if (assigned != null) gauge("assigned") { if (it in assigned) 1L else 0L }
            }
        }
    }

    private fun positions(): List<Position>? {
        // A concurrent commit can advance while we read. Read commits first, then the log ends.
        val committed = reader.committed()
        val ends = reader.ends()
        if (committed.size != partitions.count() || ends.size != partitions.count()) return null
        return partitions.map { p ->
            val saved = committed[p] ?: return null
            val end = ends[p] ?: return null
            // Prometheus stores samples as doubles. Never round an offset or clamp inconsistent lag to zero.
            if (saved < 0 || end < saved || end > 9_007_199_254_740_991L) return null
            Position(end, saved)
        }
    }

    private fun StringBuilder.gauge(name: String, value: (Int) -> Long) {
        appendLine("# TYPE lab_kafka_$name gauge")
        for (p in partitions) appendLine("lab_kafka_$name{partition=\"$p\"} " + value(p))
    }

    private fun <T> read(query: () -> T): T? = try {
        query()
    } catch (_: InterruptedException) {
        Thread.currentThread().interrupt()
        null
    } catch (_: Exception) {
        // A failed request yields an incomplete snapshot. Never include exception text or group identities.
        null
    }
}
