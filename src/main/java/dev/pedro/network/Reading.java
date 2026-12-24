package dev.pedro.network;

import java.nio.charset.StandardCharsets;
import java.util.Locale;
import java.util.regex.Pattern;

import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.json.JsonMapper;

public record Reading(String eventId, String deviceId, int latencyMs) {
    private static final Pattern ID = Pattern.compile("[a-zA-Z0-9_-]{1,64}");
    private static final JsonMapper JSON = JsonMapper.builder()
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .enable(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
            .build();

    public Reading {
        if (eventId == null || !ID.matcher(eventId).matches()
                || deviceId == null || !ID.matcher(deviceId).matches()
                || latencyMs < 0 || latencyMs > 60_000) {
            throw new IllegalArgumentException("Invalid reading");
        }
        deviceId = deviceId.toUpperCase(Locale.ROOT);
    }

    public static Reading parse(byte[] body) {
        if (body == null || body.length == 0 || body.length > 4096) {
            throw new IllegalArgumentException("Invalid message size");
        }
        var input = JSON.readTree(new String(body, StandardCharsets.UTF_8));
        if (input == null || !input.isObject() || input.size() != 3
                || !input.path("eventId").isString() || !input.path("deviceId").isString()
                || !input.path("latencyMs").isInt()) {
            throw new IllegalArgumentException("Expected a network reading");
        }
        return new Reading(input.get("eventId").asString(), input.get("deviceId").asString(),
                input.get("latencyMs").asInt());
    }

    public String status() {
        return latencyMs >= 250 ? "DEGRADED" : "HEALTHY";
    }
}
