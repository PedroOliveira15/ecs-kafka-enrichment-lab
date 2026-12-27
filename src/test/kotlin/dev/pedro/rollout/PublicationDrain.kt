package dev.pedro.rollout

import dev.pedro.network.Lease
import dev.pedro.network.OutboxStore
import org.springframework.beans.factory.annotation.Qualifier
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.context.annotation.Primary
import java.time.Duration
import java.util.concurrent.locks.ReentrantLock
import kotlin.concurrent.withLock

/** Only the test launcher registers this source. Each JVM tracks just its own publisher. */
@Configuration(proxyBeanMethods = false)
class DrainConfiguration {
    @Bean
    @Primary
    fun publicationDrain(@Qualifier("jdbcOutboxStore") delegate: OutboxStore) = PublicationDrain(delegate)
}

/**
 * The publisher calls confirm once per nonempty acknowledged subset. We can prove a clean
 * handoff only if that subset is the entire claim and SQL confirms every attempt.
 * The lock never spans either JDBC call or the intervening Kafka sends.
 */
class PublicationDrain(private val delegate: OutboxStore) : OutboxStore {
    private val lock = ReentrantLock()
    private val changed = lock.newCondition()
    private val pending = mutableSetOf<Set<Lease>>()
    private var active = 0
    private var closed = false
    private var uncertain = false

    internal val draining: Boolean get() = lock.withLock { closed }

    override fun claim(limit: Int): List<Lease> {
        lock.withLock {
            if (closed) return emptyList()
            // An admitted SQL call counts before it knows which rows it will lease.
            active++
        }
        return tracked({ delegate.claim(limit) }) { batch ->
            if (batch.isEmpty()) return@tracked true
            val ids = batch.mapTo(mutableSetOf()) { it.eventId }
            ids.size == batch.size && pending.none { old -> old.any { it.eventId in ids } } &&
                pending.add(batch.toSet())
        }
    }

    override fun confirm(acknowledged: List<Lease>): List<Duration> {
        val batch = acknowledged.toSet()
        lock.withLock {
            active++
            if (batch.size != acknowledged.size || batch !in pending) invalidate()
        }
        return tracked({ delegate.confirm(acknowledged) }) { delays ->
            delays.size == batch.size && pending.remove(batch)
        }
    }

    // Preserve both normal results and exceptions for OutboxPublisher, including partial success.
    private inline fun <T> tracked(call: () -> T, record: (T) -> Boolean): T {
        var returned = false
        try {
            val result = call()
            lock.withLock { if (!uncertain && !record(result)) invalidate() }
            returned = true
            return result
        } finally {
            lock.withLock {
                if (!returned) invalidate()
                active--
                changed.signalAll()
            }
        }
    }

    private fun invalidate() {
        uncertain = true
        pending.clear()
    }

    /** Closing admission is irreversible. A failed attempt cannot later become a successful proof. */
    fun drain(timeout: Duration) {
        require(!timeout.isNegative)
        var remaining = timeout.toNanos()
        lock.withLock {
            closed = true
            try {
                while (!uncertain && (active != 0 || pending.isNotEmpty())) {
                    if (remaining > 0L) remaining = changed.awaitNanos(remaining)
                    check(remaining > 0L) { "Publication drain timed out" }
                }
                check(!uncertain) { "Incomplete publication evidence" }
            } catch (failure: Exception) {
                invalidate()
                changed.signalAll()
                throw failure
            }
        }
    }
}
