package dev.pedro.rollout

import java.nio.file.Files
import java.util.concurrent.TimeUnit
import javax.sql.DataSource

/**
 * Two real worker JVMs inside an isolated Compose service. No Docker socket, host PID or
 * external process name is accepted. Only direct children of this trial can be stopped.
 */
internal class RolloutFleet(private val source: DataSource) : AutoCloseable {
    private data class Replica(val version: String, val process: Process)
    private val replicas = mutableMapOf<String, Replica>()
    private var expanded = false

    fun start(slot: String, version: String) {
        require(slot in setOf("worker-a", "worker-b") && slot !in replicas)
        require(version in setOf("A", "B", "C"))
        check(expanded == (version != "A"))
        if (version == "C") check(slot == "worker-b" && System.getenv("ROLLOUT_MODE") == "canary")
        val args = mutableListOf(
            "java", "-Xms48m", "-Xmx240m", "-XX:ActiveProcessorCount=2", "-XX:TieredStopAtLevel=1",
            "-Dspring.main.banner-mode=off", "-Dlogging.level.root=ERROR"
        )
        if (version == "A") {
            args += listOf("-jar", "/baseline.jar")
        } else {
            args += listOf(
                "-Dloader.path=/probe.jar", "-Dloader.main=dev.pedro.rollout.CanaryWorker",
                "-cp", "/app/network-worker.jar", "org.springframework.boot.loader.launch.PropertiesLauncher"
            )
        }
        // Use the isolated directory fixture without binding a fixed metrics port in each JVM.
        args += listOf(
            "--spring.profiles.active=rollout", "--spring.sql.init.mode=never",
            "--directory.local-fixture=true", "--spring.kafka.properties[security.protocol]=PLAINTEXT",
            "--spring.kafka.consumer.client-id=$slot-input", "--spring.kafka.producer.client-id=$slot-output",
            "--spring.kafka.consumer.properties[group.protocol]=classic",
            "--spring.kafka.consumer.properties[session.timeout.ms]=8000",
            "--spring.kafka.consumer.properties[heartbeat.interval.ms]=2000"
        )
        val launcher = ProcessBuilder(args).redirectErrorStream(true)
        launcher.environment()["ROLLOUT_READER"] = version
        val process = launcher.start()
        replicas[slot] = Replica(version, process)
        // Drain child output. Only report a bounded diagnostic, never payloads or SQL arguments.
        Thread.ofVirtual().start {
            process.inputReader().useLines { lines ->
                lines.filter { it.startsWith("ROLLOUT_WORKER_FAILURE ") }.take(1).forEach {
                    if (it.matches(Regex("ROLLOUT_WORKER_FAILURE [A-Za-z0-9_.$]+"))) {
                        println("ROLLOUT_FAILURE slot=$slot version=$version kind=" + it.substringAfter(' '))
                    }
                }
            }
        }
    }

    fun versions() = replicas.mapValues { (_, replica) ->
        check(replica.process.isAlive)
        replica.version
    }

    fun stop(slot: String) {
        val current = replicas.getValue(slot)
        val process = current.process
        check(process.isAlive)
        // Stop only this JVM from claiming rows. Its Kafka producer and JDBC pool are still alive.
        if (current.version == "B") check(request(process, ProbeRequest.DRAIN) == "drained")
        if (current.version == "C") process.destroyForcibly() else process.destroy()
        check(process.waitFor(18, TimeUnit.SECONDS))
        check(process.exitValue() in if (current.version == "C") listOf(137) else listOf(143, 0))
        replicas.remove(slot)
    }

    fun migrate(): Map<String, Boolean> {
        check(!expanded && versions().values.toList() == listOf("A", "A"))
        return exerciseMigration(source).also { expanded = true }
    }

    fun arm(watchUs: Long) {
        check(versions()["worker-b"] == "C")
        CanaryWorker.publish(CanaryWorker.armFile, RolloutGate.firstEligible(watchUs).toString())
    }

    fun blocked(): String? = CanaryWorker.blockFile.takeIf { Files.exists(it) }?.let { Files.readString(it) }

    fun conflicts(): Long {
        check(versions().values.toList() == listOf("B", "B"))
        return replicas.values.sumOf { request(it.process, ProbeRequest.COUNTER).toLong() }
    }

    private fun request(child: Process, action: ProbeRequest): String {
        val path = action.reply(child.pid())
        check(!Files.exists(path))
        child.outputStream.apply { write(action.code); flush() }
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(action.waitSeconds)
        while (!Files.exists(path)) {
            check(child.isAlive && System.nanoTime() < deadline)
            Thread.sleep(20)
        }
        return Files.readString(path)
    }

    override fun close() {
        replicas.values.forEach { it.process.destroy() }
        replicas.values.forEach {
            if (!it.process.waitFor(10, TimeUnit.SECONDS)) it.process.destroyForcibly().waitFor(5, TimeUnit.SECONDS)
        }
    }
}
