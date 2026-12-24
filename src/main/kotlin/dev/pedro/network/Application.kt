package dev.pedro.network

import io.micrometer.prometheusmetrics.PrometheusConfig
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry
import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.runApplication
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Profile
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.kafka.listener.ConsumerRecordRecoverer
import org.springframework.kafka.listener.DefaultErrorHandler
import org.springframework.scheduling.annotation.EnableScheduling
import org.springframework.util.backoff.FixedBackOff
import java.util.concurrent.TimeUnit
import javax.sql.DataSource

@SpringBootApplication(proxyBeanMethods = false)
@EnableScheduling
class Application {
    @Bean
    fun registry() = PrometheusMeterRegistry(PrometheusConfig.DEFAULT)

    @Bean
    @Profile("local")
    fun metricsServer(registry: PrometheusMeterRegistry, source: DataSource) = LocalMetricsServer(registry, source)

    @Bean
    fun sender(kafka: KafkaTemplate<String, String>) = BatchSender(
        send = { kafka.send("network.enriched.v1", it.eventId, it.body) }
    )

    @Bean
    fun errorHandler(kafka: KafkaTemplate<String, String>, metrics: WorkerMetrics): DefaultErrorHandler {
        // Keep only a replay pointer. Never copy raw readings or exception text to the failure topic.
        val recoverer = ConsumerRecordRecoverer { record, _ ->
            val position = "${record.topic()}:${record.partition()}:${record.offset()}"
            kafka.send("network.failed.v1", position, position).get(15, TimeUnit.SECONDS)
            metrics.quarantined.increment()
        }
        return DefaultErrorHandler(recoverer, FixedBackOff(500, 2))
    }
}

fun main(args: Array<String>) {
    runApplication<Application>(*args)
}
