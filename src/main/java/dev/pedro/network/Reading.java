package dev.pedro.network;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.format.DateTimeParseException;
import java.time.format.ResolverStyle;
import java.time.temporal.ChronoField;
import java.util.Locale;
import java.util.regex.Pattern;

import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

public record Reading(String eventId, String deviceId, int latencyMs, Instant observedAt) {
    private static final Pattern ID = Pattern.compile("[a-zA-Z0-9_-]{1,64}");
    // PostgreSQL stores microseconds. Reject excess precision rather than rounding a replay.
    private static final DateTimeFormatter UTC_TIME = new DateTimeFormatterBuilder()
            .appendValue(ChronoField.YEAR, 4).appendPattern("-MM-dd'T'HH:mm:ss")
            .optionalStart().appendFraction(ChronoField.NANO_OF_SECOND, 1, 6, true).optionalEnd()
            .appendLiteral('Z').toFormatter(Locale.ROOT).withResolverStyle(ResolverStyle.STRICT);
    private static final Instant MIN_TIME = Instant.parse("0001-01-01T00:00:00Z");
    private static final Instant MAX_TIME = Instant.parse("9999-12-31T23:59:59.999999Z");
    private static final JsonMapper JSON = JsonMapper.builder()
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .enable(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
            .build();

    public Reading(String eventId, String deviceId, int latencyMs) {
        this(eventId, deviceId, latencyMs, null);
    }

    public Reading {
        if (eventId == null || !ID.matcher(eventId).matches()
                || deviceId == null || !ID.matcher(deviceId).matches()
                || latencyMs < 0 || latencyMs > 60_000) {
            throw new IllegalArgumentException("Invalid reading");
        }
        if (observedAt != null && (observedAt.isBefore(MIN_TIME) || observedAt.isAfter(MAX_TIME)
                || observedAt.getNano() % 1000 != 0)) {
            throw new IllegalArgumentException("Invalid observation time");
        }
        deviceId = deviceId.toUpperCase(Locale.ROOT);
    }

    public static Reading parse(byte[] body) {
        if (body == null || body.length == 0 || body.length > 4096) {
            throw new IllegalArgumentException("Invalid message size");
        }
        var input = JSON.readTree(new String(body, StandardCharsets.UTF_8));
        if (input == null || !input.isObject() || input.size() != (input.has("observedAt") ? 4 : 3)
                || !input.path("eventId").isString() || !input.path("deviceId").isString()
                || !input.path("latencyMs").isInt()) {
            throw new IllegalArgumentException("Expected a network reading");
        }
        return new Reading(input.get("eventId").asString(), input.get("deviceId").asString(),
                input.get("latencyMs").asInt(), parseObservation(input.get("observedAt")));
    }

    private static Instant parseObservation(JsonNode value) {
        if (value == null) return null; // Only an absent field denotes a legacy event.
        if (!value.isString()) throw new IllegalArgumentException("Expected a UTC timestamp");
        try {
            return LocalDateTime.parse(value.asString(), UTC_TIME).toInstant(ZoneOffset.UTC);
        } catch (DateTimeParseException invalidDate) {
            // The parser exception includes the untrusted input.
            throw new IllegalArgumentException("Invalid observation time");
        }
    }

    public String status() {
        return latencyMs >= 250 ? "DEGRADED" : "HEALTHY";
    }
}
