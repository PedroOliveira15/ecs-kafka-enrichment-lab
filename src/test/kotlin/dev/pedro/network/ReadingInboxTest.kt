package dev.pedro.network

import org.apache.kafka.clients.consumer.ConsumerRecord
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.springframework.jdbc.datasource.AbstractDataSource

class ReadingInboxTest {
    private val inbox = ReadingInbox(object : AbstractDataSource() {
        override fun getConnection(): Nothing = error("Unexpected database access")
        override fun getConnection(username: String?, password: String?): Nothing = getConnection()
    })
    private val valid = """{"eventId":"evt-1","deviceId":"ONT-7","latencyMs":250,
        "status":"DEGRADED","team":"NOC-1","region":"MG"}"""

    @Test
    fun `rejects a missing or mismatched Kafka key before touching the database`() {
        for (key in listOf(null, "evt-2")) {
            assertThatThrownBy { inbox.accept(record(key, valid)) }
                .isInstanceOf(IllegalArgumentException::class.java)
        }
    }

    @Test
    fun `rejects ambiguous and oversized messages before opening a transaction`() {
        for (body in listOf(
            valid + "{}", valid.replaceFirst("{", """{"eventId":"evt-2","""),
            valid.replaceFirst("{", """{"extra":1,"""), valid + " ".repeat(4096)
        )) {
            assertThatThrownBy { inbox.accept(record("evt-1", body)) }
                .isInstanceOf(IllegalArgumentException::class.java)
        }
    }

    @Test
    fun `rejects inconsistent status and invalid site or device metadata`() {
        for (body in listOf(
            valid.replace("DEGRADED", "HEALTHY"), valid.replace("MG", "M"),
            valid.replace("ONT-7", "ont-7"), valid.replace("250", "\"250\"")
        )) {
            assertThatThrownBy { inbox.accept(record("evt-1", body)) }
                .isInstanceOf(IllegalArgumentException::class.java)
        }
    }

    private fun record(key: String?, body: String) =
        ConsumerRecord<String, ByteArray>("network.enriched.v1", 0, 0L, key, body.toByteArray())
}
