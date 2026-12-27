package dev.pedro.rollout

import dev.pedro.network.Reading

/** Run the identical input through each packaged parser, without loading the other JAR. */
object ContractProbe {
    @JvmStatic
    fun main(args: Array<String>) {
        val base = """{"eventId":"probe","deviceId":"ont-07","latencyMs":250}"""
        val next = base.dropLast(1) + ""","observedAt":"2026-12-20T14:00:00Z"}"""
        check(Reading.parse(base.toByteArray()).eventId() == "probe")
        when (args.single()) {
            "A" -> {
                val failure = runCatching { Reading.parse(next.toByteArray()) }.exceptionOrNull()
                check(failure is IllegalArgumentException && failure.message == "Expected a network reading")
                println("A | original accepted | extended rejected")
            }
            "B" -> {
                check(Reading.parse(next.toByteArray()).observedAt().toString() == "2026-12-20T14:00:00Z")
                println("B | original accepted | extended accepted")
            }
            else -> error("Unknown reader")
        }
    }
}
