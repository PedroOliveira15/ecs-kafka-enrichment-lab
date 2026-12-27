package dev.pedro.rollout

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import dev.pedro.network.RolloutTraffic
import tools.jackson.databind.json.JsonMapper
import java.util.concurrent.ExecutionException
import kotlin.system.exitProcess

/** One local round per disposable Compose environment. All reported times use the traffic clock. */
object RolloutProbe {
    private const val first = "worker-a"
    private const val second = "worker-b"
    private var stage = "startup"

    private enum class Trial(val label: String, val replacement: String?) {
        CONTROL("control", null), RESTART("restart", "B"), CANARY("canary", "C")
    }

    @JvmStatic
    fun main(args: Array<String>) {
        try {
            check(System.getenv("SPRING_PROFILES_ACTIVE") == "local")
            val trial = Trial.entries.single { it.label == System.getenv("ROLLOUT_MODE") }
            val config = HikariConfig().apply {
                jdbcUrl = "jdbc:postgresql://postgres:5432/telemetry?connectTimeout=5&socketTimeout=10"
                username = "telemetry"
                password = checkNotNull(System.getenv("SPRING_DATASOURCE_PASSWORD")).also { check(it.isNotEmpty()) }
                maximumPoolSize = 6
                connectionTimeout = 5000
            }
            val result = HikariDataSource(config).use { source ->
                RolloutFleet(source).use { fleet ->
                    RolloutTraffic(source).use { traffic -> run(trial, fleet, traffic) }
                }
            }
            println("ROLLOUT_RESULT " + JsonMapper.builder().build().writeValueAsString(result))
        } catch (failure: Throwable) {
            val cause = if (failure is ExecutionException) failure.cause ?: failure else failure
            val line = cause.stackTrace.firstOrNull { it.className.startsWith("dev.pedro.") }
            val where = line?.let { "${it.fileName}#${it.lineNumber}" } ?: "-"
            println("ROLLOUT_FAILURE stage=$stage kind=${cause.javaClass.simpleName} at=$where")
            exitProcess(1)
        }
    }

    private fun run(trial: Trial, fleet: RolloutFleet, traffic: RolloutTraffic): Map<String, Any?> {
        // Keep a bounded, numeric trail even if the trial is rejected before producing evidence.
        fun mark(name: String, us: Long) = println("ROLLOUT_TIMING $name=$us")

        // Do not let a stale group member with a reused client ID pass for a fresh assignment.
        fun remove(slot: String) {
            fleet.stop(slot)
            val survivor = if (slot == first) second else first
            check(traffic.singleOwner(survivor).getValue(survivor).sorted() == listOf(0, 1, 2, 3))
        }

        stage = "legacy"
        fleet.start(first, "A")
        fleet.start(second, "A")
        val legacy = traffic.warmup("legacy")
        check(fleet.versions() == mapOf(first to "A", second to "A"))

        stage = "migration"
        val migration = fleet.migrate()
        check(listOf("lockTimeout", "populated", "idempotent").all { migration[it] == true })

        stage = "mixed"
        remove(second)
        fleet.start(second, "B")
        val mixed = traffic.warmup("mixed")
        check(fleet.versions() == mapOf(first to "A", second to "B"))

        stage = "compatible"
        remove(first)
        fleet.start(first, "B")
        val compatible = traffic.warmup("compatible")
        stage = "enable"
        traffic.start()
        traffic.waitUntil(1_750_000L) // Between scheduled ticks, before the first extended tick at 2 s.
        RolloutGate.compatible(fleet.versions(), traffic.owners())
        val enable = traffic.enable()

        stage = "candidate"
        traffic.waitUntil(6_000_000L)
        val replace = trial.replacement?.let { version ->
            val started = traffic.us()
            remove(second)
            fleet.start(second, version)
            started
        }
        val candidateOwners = traffic.owners()
        check(fleet.versions() == mapOf(first to "B", second to (trial.replacement ?: "B")))
        val ready = traffic.us()
        mark("ready", ready)
        check(ready <= 35_000_000L)

        stage = "watch"
        traffic.waitUntil(maxOf(20_000_000L, ready + 1_000_000L))
        stage = "precheck"
        traffic.requireHealthyWindow(RolloutGate.budgetUs)
        val watch = traffic.us()
        stage = "observe"
        if (trial == Trial.CANARY) fleet.arm(watch)
        mark("watch", watch)
        val decision = RolloutGate.observe(watch, traffic::us, traffic::oldestPendingUs, traffic::waitUntil)
        val disable = traffic.disable()
        decision.triggerUs?.let { mark("trigger", it) }
        val triggered = decision.triggerUs != null
        check(triggered == (trial == Trial.CANARY))

        stage = "checkpoint"
        val blocked = fleet.blocked()
        check((blocked != null) == triggered)
        val checkpoint = blocked?.let {
            check(it.matches(Regex("roll-[0-9]{4}")))
            traffic.checkpoint(
                it, RolloutGate.budgetUs, watch, checkNotNull(decision.triggerUs), candidateOwners.getValue(second)
            ).also { proof ->
                val partition = proof["partition"]
                check(partition is Int && partition in candidateOwners.getValue(second))
                check(proof["sqlAbsent"] == true)
            }
        }

        // A clean second restart is the baseline for removing C. No old binary is eligible here.
        stage = "rollback"
        val rollback = trial.replacement?.let { traffic.us() }
        val removed = rollback?.let {
            fleet.stop(second)
            traffic.us()
        }
        val takeover = removed?.let {
            mark("removed", it)
            check(traffic.singleOwner(first).getValue(first).sorted() == listOf(0, 1, 2, 3))
            traffic.us().also { at ->
                mark("takeover", at)
                fleet.start(second, "B")
            }
        }
        val restoredOwners = traffic.owners()
        RolloutGate.compatible(fleet.versions(), restoredOwners)
        val restored = traffic.us()
        mark("restored", restored)
        check(restored < 60_000_000L)

        stage = "reconcile"
        val drained = traffic.drain()
        val evidence = traffic.finish(RolloutGate.budgetUs)
        val conflicts = fleet.conflicts()
        check(conflicts == 2L)
        return mapOf(
            "mode" to trial.label, "budgetUs" to RolloutGate.budgetUs,
            "warmup" to mapOf("legacy" to legacy, "mixed" to mixed, "compatible" to compatible),
            "migration" to migration,
            "timelineUs" to mapOf(
                "enable" to enable, "replace" to replace, "ready" to ready, "watch" to watch,
                "trigger" to decision.triggerUs, "disable" to disable, "rollback" to rollback,
                "removed" to removed, "takeover" to takeover, "restored" to restored, "drained" to drained
            ),
            "candidateOwners" to candidateOwners, "restoredOwners" to restoredOwners,
            "blockedKey" to blocked, "checkpoint" to checkpoint, "samples" to decision.samples,
            "traffic" to evidence, "conflicts" to conflicts
        )
    }
}
