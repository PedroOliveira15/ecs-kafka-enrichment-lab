package dev.pedro.network

import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Component
import tools.jackson.databind.DeserializationFeature
import tools.jackson.databind.json.JsonMapper
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration

data class Site(val region: String, val team: String) {
    init {
        require(region.matches(Regex("[A-Z]{2}")) && team.matches(Regex("[A-Z0-9-]{1,40}"))) {
            "Invalid site metadata"
        }
    }
}

@Component
class DeviceDirectory(
    @Value("\${directory.url}") private val origin: URI,
    @Value("\${directory.local-fixture:false}") localFixture: Boolean
) : AutoCloseable {
    init {
        val local = localFixture && origin.toString() == "http://directory:8080"
        require(origin.host != null && origin.rawUserInfo == null && origin.rawQuery == null &&
            origin.rawFragment == null && origin.rawPath in setOf("", "/") &&
            (origin.scheme == "https" || local)) {
            "Provide a trusted HTTPS directory origin or enable the private Compose fixture."
        }
    }

    private val json = JsonMapper.builder()
        .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
        .enable(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
        .build()
    private val client = HttpClient.newBuilder()
        .connectTimeout(Duration.ofSeconds(2))
        .followRedirects(HttpClient.Redirect.NEVER)
        .build()

    fun lookup(deviceId: String): Site {
        require(deviceId.matches(Regex("[A-Z0-9_-]{1,64}"))) { "Invalid device identifier" }
        val request = HttpRequest.newBuilder(origin.resolve("/devices/$deviceId"))
            .header("Accept", "application/json")
            .timeout(Duration.ofSeconds(3)).GET().build()

        // This directory contract requires a known response size before buffering.
        val response = client.send(request, HttpResponse.BodyHandler<ByteArray> { info ->
            check(info.statusCode() == 200) { "Directory returned HTTP ${info.statusCode()}" }
            val headers = info.headers()
            val type = headers.firstValue("Content-Type").orElse("").substringBefore(';').trim()
            check(type.equals("application/json", ignoreCase = true)) { "Unexpected content type" }
            check(headers.firstValueAsLong("Content-Length").orElse(-1) in 1L..4096L &&
                headers.firstValue("Transfer-Encoding").isEmpty) { "Unexpected directory response size" }
            HttpResponse.BodySubscribers.ofByteArray()
        })
        val data = json.readTree(response.body())
        check(data.path("region").isString && data.path("team").isString) { "Expected site metadata" }
        return Site(data.path("region").asString(), data.path("team").asString())
    }

    override fun close() = client.close()
}
