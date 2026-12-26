package dev.pedro.failover

import dev.pedro.network.Application
import dev.pedro.network.Lease
import dev.pedro.network.OutboxStore
import org.springframework.beans.factory.annotation.Qualifier
import org.springframework.beans.factory.annotation.Value
import org.springframework.boot.SpringApplication
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.context.annotation.Primary
import java.time.Duration
import javax.sql.DataSource

/** Loaded explicitly from test classes alongside the packaged application. */
object FailoverWorker {
    @JvmStatic
    fun main(args: Array<String>) {
        check(System.getenv("SPRING_PROFILES_ACTIVE") == "local")
        val worker = System.getenv("FAILOVER_WORKER_ID")
        require(worker == "worker-a" || worker == "worker-b") { "Invalid FAILOVER_WORKER_ID" }
        SpringApplication(Application::class.java, FailoverConfiguration::class.java).run(
            *args,
            "--spring.kafka.consumer.client-id=$worker-input",
            "--spring.kafka.producer.client-id=$worker-output"
        )
    }
}

// Outside the application's component scan. Only the test launcher adds this source.
@Configuration(proxyBeanMethods = false)
class FailoverConfiguration {
    @Bean
    @Primary
    fun gatedStore(
        @Qualifier("jdbcOutboxStore") delegate: OutboxStore,
        source: DataSource,
        @Value("\${FAILOVER_WORKER_ID}") worker: String,
        @Value("\${FAILOVER_MODE}") mode: String
    ): OutboxStore {
        require(mode == "control" || mode == "crash") { "Invalid FAILOVER_MODE" }
        return GatedStore(delegate, mode == "crash") { lease ->
            // Commit the witness independently and return the connection before waiting.
            source.connection.use { connection ->
                check(connection.autoCommit) { "Gate requires autocommit" }
                connection.prepareStatement(
                    """INSERT INTO failover_gate(worker, event_id, attempt)
                       SELECT ?, event_id, attempts::integer FROM event_outbox
                       WHERE event_id = ? AND attempts = ? AND published_at IS NULL
                         AND available_at > clock_timestamp()"""
                ).use { statement ->
                    statement.queryTimeout = 5
                    statement.setString(1, worker)
                    statement.setString(2, lease.eventId)
                    statement.setLong(3, lease.attempt)
                    check(statement.executeUpdate() == 1) { "Expected a live first lease at the gate" }
                }
            }
        }
    }
}

internal class GatedStore(
    private val delegate: OutboxStore,
    private val crash: Boolean,
    private val awaitKill: () -> Unit = { Thread.sleep(120_000) },
    private val record: (Lease) -> Unit
) : OutboxStore by delegate {
    override fun confirm(acknowledged: List<Lease>): List<Duration> {
        if (crash) {
            val target = acknowledged.firstOrNull { it.eventId == "fail-0001" && it.attempt == 1L }
            if (target != null) {
                record(target)
                awaitKill()
                error("Timed out waiting for the harness to kill the publishing worker")
            }
        }
        return delegate.confirm(acknowledged)
    }
}
