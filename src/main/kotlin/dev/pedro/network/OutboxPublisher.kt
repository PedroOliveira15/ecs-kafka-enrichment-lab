package dev.pedro.network

import org.slf4j.LoggerFactory
import org.springframework.scheduling.annotation.SchedulingConfigurer
import org.springframework.scheduling.config.ScheduledTaskRegistrar
import org.springframework.stereotype.Component

@Component
class OutboxPublisher(
    private val store: OutboxStore,
    private val sender: BatchSender,
    private val policy: OutboxPolicy,
    private val metrics: WorkerMetrics
) : SchedulingConfigurer, Runnable {
    private val log = LoggerFactory.getLogger(javaClass)

    override fun configureTasks(registrar: ScheduledTaskRegistrar) {
        registrar.addTriggerTask(this) { context ->
            context.lastCompletion()?.plusMillis(policy.delayMs) ?: context.clock.instant()
        }
    }

    override fun run() {
        val result = try {
            publishBatch()
        } catch (_: InterruptedException) {
            Thread.currentThread().interrupt()
            PollResult.FAILURE
        } catch (failure: Exception) {
            // Never log payloads, SQL parameters or exception messages.
            log.warn("Outbox pass failed ({})", failure.javaClass.simpleName)
            PollResult.FAILURE
        }
        policy.after(result)
        metrics.poll(result)
    }

    private fun publishBatch(): PollResult {
        val batch = store.claim(policy.batchSize)
        if (batch.isEmpty()) return PollResult.EMPTY
        metrics.claimed(batch.size)
        val acknowledged = sender.acknowledged(batch)
        if (acknowledged.isEmpty()) {
            metrics.delivered(emptyList(), batch.size, 0)
            return PollResult.FAILURE
        }
        val delays = try {
            store.confirm(acknowledged)
        } catch (failure: Exception) {
            // Count the failed call once per batch. The SQL outcome may be unknown.
            metrics.confirmationFailures.increment()
            throw failure
        }
        metrics.delivered(delays, batch.size - acknowledged.size, acknowledged.size - delays.size)
        return if (batch.size == delays.size) PollResult.WORK else PollResult.FAILURE
    }
}
