package dev.pedro.rollout

import dev.pedro.network.Application
import dev.pedro.network.WorkerMetrics
import org.springframework.boot.SpringApplication
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.kafka.listener.RecordInterceptor
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardCopyOption
import kotlin.system.exitProcess

/** Test entry point. B runs the application unchanged. C adds a single pre-parse stall. */
object CanaryWorker {
    val armFile: Path = Path.of("/tmp/rollout-armed")
    val blockFile: Path = Path.of("/tmp/rollout-blocked")

    @JvmStatic
    fun main(args: Array<String>) {
        try {
            check(System.getenv("SPRING_PROFILES_ACTIVE") == "local")
            val app = when (System.getenv("ROLLOUT_READER")) {
                "B" -> SpringApplication(Application::class.java)
                "C" -> SpringApplication(Application::class.java, TestDelay::class.java)
                else -> error("Expected a compatible reader")
            }
            val context = app.run(*args)
            // One snapshot per surviving JVM, requested through the parent's private pipe.
            if (System.`in`.read() == 1) {
                val count = context.getBean(WorkerMetrics::class.java).observationConflicts.count().toLong()
                val file = Files.writeString(Files.createTempFile("counter", ".tmp"), count.toString())
                Files.move(file, Path.of("/tmp/conflicts-${ProcessHandle.current().pid()}"), StandardCopyOption.ATOMIC_MOVE)
            }
        } catch (failure: Throwable) {
            println("ROLLOUT_WORKER_FAILURE " + generateSequence(failure) { it.cause }.last().javaClass.simpleName)
            exitProcess(1)
        }
    }
}

@Configuration(proxyBeanMethods = false)
class TestDelay {
    @Bean
    fun delayOnCommand(): RecordInterceptor<Any, Any> {
        check(System.getenv("ROLLOUT_MODE") == "canary")
        return RecordInterceptor { record, _ ->
            if (Files.exists(CanaryWorker.armFile)) {
                val key = record.key().toString()
                check(key.matches(Regex("roll-[0-9]{4}")))
                Files.writeString(CanaryWorker.blockFile, key)
                Thread.sleep(90_000)
                error("Candidate was not removed")
            }
            record
        }
    }
}
