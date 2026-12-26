package dev.pedro.network

import io.micrometer.prometheusmetrics.PrometheusConfig
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Test
import java.io.IOException
import java.net.http.HttpConnectTimeoutException
import java.net.http.HttpTimeoutException

class WorkerMetricsTest {
    private val registry = PrometheusMeterRegistry(PrometheusConfig.DEFAULT)
    private val metrics = WorkerMetrics(registry, OutboxPolicy(2, 1000))

    @AfterEach
    fun close() = registry.close()

    @Test
    fun `HTTP status errors and malformed responses do not indicate a timeout`() {
        metrics.lookupFailed(IOException("Directory returned HTTP 503"))
        metrics.lookupFailed(IllegalArgumentException("Invalid site metadata"))
        assertThat(registry.get("lab.directory.failures").counter().count()).isEqualTo(2.0)
        assertThat(registry.get("lab.directory.timeouts").counter().count()).isZero()
    }

    @Test
    fun `connect and request deadlines increment both counters without exposing failure details`() {
        metrics.lookupFailed(HttpConnectTimeoutException("private-device"))
        metrics.lookupFailed(HttpTimeoutException("private-host"))
        assertThat(registry.get("lab.directory.failures").counter().count()).isEqualTo(2.0)
        assertThat(registry.get("lab.directory.timeouts").counter().count()).isEqualTo(2.0)
        assertThat(registry.scrape()).contains("lab_directory_timeouts_total 2")
            .doesNotContain("private-device", "private-host", "HttpConnectTimeoutException")
    }
}
