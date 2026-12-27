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
import java.time.Duration
import kotlin.system.exitProcess

/** Each child receives exactly one request on a private pipe before it leaves the trial. */
internal enum class ProbeRequest(val code: Int, val waitSeconds: Long) {
    COUNTER(1, 5L), DRAIN(2, 8L);

    fun reply(pid: Long): Path = Path.of("/tmp/rollout-$pid-$name")
}

/** Test entry point. Only a planned handoff requests a drain. The failed canary is killed. */
object CanaryWorker {
    val armFile: Path = Path.of("/tmp/rollout-armed")
    val blockFile: Path = Path.of("/tmp/rollout-blocked")

    fun publish(path: Path, value: String) {
        val file = Files.writeString(Files.createTempFile("rollout", ".tmp"), value)
        Files.move(file, path, StandardCopyOption.ATOMIC_MOVE)
    }

    @JvmStatic
    fun main(args: Array<String>) {
        try {
            check(System.getenv("SPRING_PROFILES_ACTIVE") == "local")
            val main = Application::class.java
            val drain = DrainConfiguration::class.java
            val app = when (System.getenv("ROLLOUT_READER")) {
                "B" -> SpringApplication(main, drain)
                "C" -> SpringApplication(main, drain, TestDelay::class.java)
                else -> error("Expected a compatible reader")
            }
            val context = app.run(*args)
            val code = System.`in`.read()
            if (code == -1) return
            val request = ProbeRequest.entries.single { it.code == code }
            val reply = when (request) {
                ProbeRequest.DRAIN -> {
                    context.getBean(PublicationDrain::class.java).drain(Duration.ofSeconds(6))
                    "drained"
                }
                ProbeRequest.COUNTER ->
                    context.getBean(WorkerMetrics::class.java).observationConflicts.count().toLong().toString()
            }
            publish(request.reply(ProcessHandle.current().pid()), reply)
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
                val firstEligible = Files.readString(CanaryWorker.armFile).toInt()
                val key = record.key().toString()
                check(key.matches(Regex("roll-[0-9]{4}")))
                if (key.substringAfter('-').toInt() >= firstEligible) {
                    CanaryWorker.publish(CanaryWorker.blockFile, key)
                    Thread.sleep(90_000)
                    error("Candidate was not removed")
                }
            }
            record
        }
    }
}
