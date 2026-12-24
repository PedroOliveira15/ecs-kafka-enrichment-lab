package dev.pedro.network

import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.runApplication
import org.springframework.context.annotation.Bean
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.kafka.listener.ConsumerRecordRecoverer
import org.springframework.kafka.listener.DefaultErrorHandler
import org.springframework.scheduling.annotation.EnableScheduling
import org.springframework.util.backoff.FixedBackOff
import java.util.concurrent.TimeUnit

@SpringBootApplication(proxyBeanMethods = false)
@EnableScheduling
class Application {
    @Bean
    fun errorHandler(kafka: KafkaTemplate<String, String>): DefaultErrorHandler {
        // Keep only a replay pointer. Never copy raw readings or exception text to the failure topic.
        val recoverer = ConsumerRecordRecoverer { record, _ ->
            val position = "${record.topic()}:${record.partition()}:${record.offset()}"
            kafka.send("network.failed.v1", position, position).get(15, TimeUnit.SECONDS)
        }
        return DefaultErrorHandler(recoverer, FixedBackOff(500, 2))
    }
}

fun main(args: Array<String>) {
    runApplication<Application>(*args)
}
