package dev.pedro.network

import java.security.MessageDigest
import java.util.HexFormat

internal data class FailoverInput(val id: String, val partition: Int, val latency: Int) {
    val body = """{"eventId":"$id","deviceId":"ONT-07","latencyMs":$latency}"""
}

internal object FailoverWorkload {
    const val seed = 4217
    val warmup = FailoverInput("warmup", 0, 10)
    val unique = (1..1000).map { i ->
        FailoverInput("fail-" + i.toString().padStart(4, '0'), (i - 1) % 4, 20 + (seed + 37 * i) % 200)
    }
    val expected = unique.associateBy { it.id }
    val sentinel = unique.first()
    val witnesses = unique.subList(1, 5)

    // Stride 73 is coprime with 1000. These 100 distinct replays reuse the original keys and bytes.
    val remaining = unique.drop(5) + List(100) { unique[(seed + 73 * it) % unique.size] }

    fun digest(acknowledged: List<FailoverInput>): String {
        val hash = MessageDigest.getInstance("SHA-256")
        for (input in acknowledged) {
            hash.update("${input.partition}\t${input.id}\t${input.body}\n".toByteArray())
        }
        return HexFormat.of().formatHex(hash.digest())
    }

    /** One digit per expected ID in ascending order. Equal totals cannot hide a missing ID. */
    fun counts(ids: List<String>, sentinelCopies: Int = 1): String {
        val counts = ids.groupingBy { it }.eachCount()
        check(counts.keys == expected.keys)
        return unique.joinToString("") { input ->
            val count = counts.getValue(input.id)
            check(count == if (input == sentinel) sentinelCopies else 1)
            count.toString()
        }
    }
}
