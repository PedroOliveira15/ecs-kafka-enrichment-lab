package dev.pedro.network

import io.micrometer.prometheusmetrics.PrometheusConfig
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Test
import java.time.Instant

class ReadingReplayTest {
    private val registry = PrometheusMeterRegistry(PrometheusConfig.DEFAULT)
    private val metrics = WorkerMetrics(registry, OutboxPolicy(2, 1000))
    private val time = Instant.parse("2026-12-20T14:00:00.123456Z")
    private val legacy = Reading("private-event", "private-device", 123)
    private val modern = Reading(legacy.eventId(), legacy.deviceId(), legacy.latencyMs(), time)

    @AfterEach
    fun close() = registry.close()

    @Test
    fun `same timestamp and absent timestamp do not conflict`() {
        stored(time).verifyReplay(modern, metrics)
        stored(time).verifyReplay(legacy, metrics)
        stored(null).verifyReplay(legacy, metrics)
        assertThat(metrics.observationConflicts.count()).isZero()
    }

    @Test
    fun `a changed or late timestamp is counted without identifying labels`() {
        stored(null).verifyReplay(modern, metrics)
        stored(time.plusNanos(1000)).verifyReplay(modern, metrics)
        assertThat(metrics.observationConflicts.count()).isEqualTo(2.0)
        assertThat(metrics.observationConflicts.id.tags).isEmpty()
        assertThat(registry.scrape()).contains("lab_readings_observation_conflicts_total 2")
            .doesNotContain(legacy.eventId(), legacy.deviceId(), time.toString())
    }

    @Test
    fun `identity conflicts still fail before any timestamp comparison`() {
        for (invalid in listOf(
            Reading(legacy.eventId(), "other", 123, time),
            Reading(legacy.eventId(), legacy.deviceId(), 124, time)
        )) {
            assertThatThrownBy { stored(null).verifyReplay(invalid, metrics) }
                .isInstanceOf(IllegalArgumentException::class.java)
                .hasMessage("Event ID reused with different data")
        }
        assertThat(metrics.observationConflicts.count()).isZero()
    }

    private fun stored(first: Instant?) = StoredReading(legacy.deviceId(), legacy.latencyMs(), first, true)
}
