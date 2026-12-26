package dev.pedro.network

import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import java.net.InetSocketAddress
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Clock
import java.time.Duration
import java.time.Instant
import java.time.ZoneOffset
import java.util.concurrent.TimeoutException

class PartitionObserverTest {
    private val clock = Clock.fixed(Instant.ofEpochSecond(1800000000L), ZoneOffset.UTC)
    private val source = FakeGroup()
    private val metrics = PartitionMetrics(source, clock)

    @Test
    fun `read commits before log ends and expose only bounded per-partition gauges`() {
        val body = metrics.scrape()
        assertThat(source.calls).containsExactly("committed", "ends", "assigned")
        assertThat(body).endsWith("\n").doesNotContain("worker", "network.readings", "consumer_id")
        val samples = body.lineSequence().filter { it.isNotBlank() && !it.startsWith('#') }.toList()
        assertThat(samples).containsExactlyElementsOf(buildList {
            add("lab_kafka_snapshot_up 1")
            add("lab_kafka_sample_timestamp_seconds 1800000000")
            for ((name, values) in listOf(
                "end_offset" to listOf(35, 42, 25, 0),
                "committed_offset" to listOf(4, 10, 24, 0),
                "lag_records" to listOf(31, 32, 1, 0),
                "assigned" to listOf(1, 0, 1, 0)
            )) {
                for ((p, value) in values.withIndex()) add("lab_kafka_$name{partition=\"$p\"} $value")
            }
        })
    }

    @Test
    fun `one incomplete or inconsistent partition invalidates all four offsets`() {
        for (bad in listOf<List<Long?>>(
            listOf(4, null, 24, 0), listOf(4, -1, 24, 0), listOf(4, 43, 24, 0),
            listOf(4, 10, 24), listOf(4, 10, 24, 0, 1)
        )) {
            source.commits = bad
            assertUnavailable(metrics.scrape())
        }
        source.commits = listOf(4, 10, 24, 0)
        source.logEnds = listOf(35, 42, null, 0)
        assertUnavailable(metrics.scrape())
        source.logEnds = listOf(35, 42, 25, 9_007_199_254_740_992L)
        assertUnavailable(metrics.scrape())
        assertThat(source.calls).doesNotContain("assigned")
    }

    @Test
    fun `failed scrapes cannot recycle old offsets or leak exception details`() {
        assertThat(metrics.scrape()).contains("lab_kafka_snapshot_up 1")
        source.fail = "committed"
        assertUnavailable(metrics.scrape())
        source.fail = "ends"
        assertUnavailable(metrics.scrape())
        source.fail = null
        source.commits = source.logEnds
        assertThat(metrics.scrape()).contains("lab_kafka_snapshot_up 1", "lab_kafka_lag_records{partition=\"0\"} 0")
        assertThat(source.calls.count { it == "committed" }).isEqualTo(4)
    }

    @Test
    fun `unknown or timed out ownership differs from a known empty assignment`() {
        source.owners = null
        assertThat(metrics.scrape()).contains("lab_kafka_snapshot_up 1").doesNotContain("lab_kafka_assigned")
        source.fail = "assigned"
        assertThat(metrics.scrape()).contains("lab_kafka_lag_records{partition=\"0\"} 31")
            .doesNotContain("lab_kafka_assigned", "private")
        source.fail = null
        source.owners = emptySet()
        assertThat(metrics.scrape().lineSequence().filter { it.startsWith("lab_kafka_assigned") }.toList())
            .hasSize(4).allMatch { it.endsWith(" 0") }
    }

    @Test
    fun `isolated HTTP endpoint accepts exact GET only and never caches a measurement`() {
        val server = PartitionObserver.start(InetSocketAddress("127.0.0.1", 0), metrics)
        try {
            val origin = "http://127.0.0.1:" + server.address.port
            HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build().use { client ->
                fun request(path: String, method: String = "GET"): HttpResponse<String> {
                    val query = HttpRequest.newBuilder(URI.create(origin + path)).timeout(Duration.ofSeconds(3))
                        .method(method, HttpRequest.BodyPublishers.noBody()).build()
                    return client.send(query, HttpResponse.BodyHandlers.ofString())
                }
                assertThat(request("/metrics?topic=other").statusCode()).isEqualTo(404)
                assertThat(request("/metrics/other").statusCode()).isEqualTo(404)
                assertThat(request("/metrics", "POST").statusCode()).isEqualTo(405)
                assertThat(source.calls).isEmpty()
                val ok = request("/metrics")
                assertThat(ok.statusCode()).isEqualTo(200)
                assertThat(ok.headers().firstValue("Content-Type")).hasValue("text/plain; version=0.0.4; charset=utf-8")
                assertThat(ok.headers().firstValue("Cache-Control")).hasValue("no-store")
                assertThat(ok.body()).contains("lab_kafka_snapshot_up 1")
                source.fail = "committed"
                val failure = request("/metrics")
                assertThat(failure.statusCode()).isEqualTo(200)
                assertUnavailable(failure.body())
            }
        } finally {
            server.stop(0)
        }
    }

    private fun assertUnavailable(text: String) {
        assertThat(text).contains("lab_kafka_snapshot_up 0", "lab_kafka_sample_timestamp_seconds 1800000000")
            .doesNotContain("partition=", "lab_kafka_lag_records", "private", "TimeoutException")
    }

    private class FakeGroup : PartitionReader {
        val calls = mutableListOf<String>()
        var commits: List<Long?> = listOf(4, 10, 24, 0)
        var logEnds: List<Long?> = listOf(35, 42, 25, 0)
        var owners: Set<Int>? = setOf(0, 2)
        var fail: String? = null

        private fun <T> read(name: String, value: T): T {
            calls.add(name)
            if (name == fail) throw TimeoutException("private-group-id")
            return value
        }

        override fun committed() = read("committed", commits)
        override fun ends() = read("ends", logEnds)
        override fun assigned() = read("assigned", owners)
    }
}
