package dev.pedro.network

import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.DistributionSummary
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Timer
import org.springframework.stereotype.Component
import java.net.http.HttpTimeoutException
import java.time.Duration
import java.util.Locale

@Component
class WorkerMetrics(registry: MeterRegistry, policy: OutboxPolicy) {
    private val polls = PollResult.entries.associateWith {
        registry.counter("lab.outbox.polls", "result", it.name.lowercase(Locale.ROOT))
    }
    private val sizes = DistributionSummary.builder("lab.outbox.batch")
        .description("Rows reserved in each nonempty claim")
        .register(registry)
    private val age = Timer.builder("lab.outbox.delivery")
        .description("Time between outbox insertion and the confirmed publication marker")
        .serviceLevelObjectives(*listOf(10L, 25L, 50L, 100L, 250L, 500L, 1000L, 2000L, 5000L, 15000L, 60000L)
            .map(Duration::ofMillis).toTypedArray())
        .register(registry)
    private val unconfirmed = registry.counter("lab.outbox.unconfirmed")
    private val stale = registry.counter("lab.outbox.stale")
    val replayed = registry.counter("lab.readings.replayed")
    val observationConflicts = Counter.builder("lab.readings.observation.conflicts")
        .description("Deliveries with a supplied timestamp different from the first stored value")
        .register(registry)
    val quarantined = registry.counter("lab.readings.quarantined")
    val confirmationFailures = Counter.builder("lab.outbox.confirmation.failures")
        .description("Failed outbox confirmation calls after at least one Kafka acknowledgment")
        .register(registry)
    private val lookupFailures = registry.counter("lab.directory.failures")
    private val lookupTimeouts = Counter.builder("lab.directory.timeouts")
        .description("Directory lookups that exceeded the HTTP client connect or request deadline")
        .register(registry)

    init {
        registry.gauge("lab.outbox.delay.seconds", policy) { it.delayMs / 1000.0 }
    }

    fun lookupFailed(failure: Exception) {
        lookupFailures.increment()
        // HttpConnectTimeoutException is a subtype. HTTP status errors are not client timeouts.
        if (failure is HttpTimeoutException) lookupTimeouts.increment()
    }

    fun poll(result: PollResult) = polls.getValue(result).increment()

    fun claimed(count: Int) = sizes.record(count.toDouble())

    fun delivered(delays: List<Duration>, missingReplies: Int, lostLeases: Int) {
        delays.forEach(age::record)
        unconfirmed.increment(missingReplies.toDouble())
        stale.increment(lostLeases.toDouble())
    }
}
