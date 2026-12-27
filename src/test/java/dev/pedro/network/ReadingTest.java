package dev.pedro.network;

import java.nio.charset.StandardCharsets;
import java.time.Instant;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ReadingTest {
    @Test
    void normalizesDeviceAndPreservesBusinessKey() {
        var reading = parse("""
                {"eventId":"evt-01","deviceId":"ont-07","latencyMs":250}
                """);
        assertThat(reading).isEqualTo(new Reading("evt-01", "ONT-07", 250));
        assertThat(reading.observedAt()).isNull();
        assertThat(reading.status()).isEqualTo("DEGRADED");
        assertThat(new Reading("x", "a", 249).status()).isEqualTo("HEALTHY");
    }

    @Test
    void acceptsUtcSecondsAndPostgresMicrosecondPrecisionWithoutChangingStatus() {
        for (String timestamp : new String[] {
                "0001-01-01T00:00:00Z", "2026-12-20T14:00:00Z", "2024-02-29T09:24:30.1Z",
                "2026-12-20T14:00:00.000001Z", "9999-12-31T23:59:59.999999Z"}) {
            var reading = parse("""
                    {"observedAt":"%s","deviceId":"ont-07","latencyMs":249,"eventId":"evt-01"}
                    """.formatted(timestamp));
            assertThat(reading).isEqualTo(new Reading("evt-01", "ONT-07", 249, Instant.parse(timestamp)));
            assertThat(reading.status()).isEqualTo("HEALTHY");
        }
    }

    @Test
    void rejectsAmbiguousDatesAndPrecisionLossWithoutEchoingInput() {
        for (String invalid : new String[] {
                "0000-01-01T00:00:00Z", "2026-02-29T10:00:00Z", "2026-12-20T24:00:00Z",
                "2026-12-20T14:00:60Z", "2026-12-20T14:00:00", "2026-12-20T14:00:00+00:00",
                "2026-12-20T15:00:00+01:00", "2026-12-20T14:00:00.1234567Z", "2026-12-20T14:00:00.Z",
                "2026-12-20T14:00Z", "2026-12-20t14:00:00z", "sensitive-value"}) {
            assertThatThrownBy(() -> parse("""
                    {"eventId":"a","deviceId":"b","latencyMs":20,"observedAt":"%s"}
                    """.formatted(invalid)))
                    .as(invalid).isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("Invalid observation time").hasNoCause();
        }
        assertThatThrownBy(() -> new Reading("a", "b", 20, Instant.ofEpochSecond(0, 1)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void requiresAnOmittedOrWellTypedTimestampAndNoAdditionalKeys() {
        String base = "{\"eventId\":\"a\",\"deviceId\":\"b\",\"latencyMs\":20,";
        String field = "\"observedAt\":\"2026-12-20T14:00:00Z\"";
        for (String invalid : new String[] {"null", "0", "false", "{}", "[]", "\"\""}) {
            assertThatThrownBy(() -> parse(base + "\"observedAt\":" + invalid + "}"))
                    .as(invalid).isInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(() -> parse(base + field + ",\"unknown\":1}"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> parse(base + field + "," + field + "}"))
                .isInstanceOf(RuntimeException.class);
        assertThatThrownBy(() -> parse(base.replace("\"latencyMs\":20,", "") + field + "}"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @ParameterizedTest
    @ValueSource(strings = {"-1", "60001", "1.3", "\"250\"", "true", "null"})
    void requiresAnIntegerInRange(String value) {
        assertThatThrownBy(() -> parse("""
                {"eventId":"a","deviceId":"b","latencyMs":%s}
                """.formatted(value))).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void rejectsAmbiguousOrOversizedInputs() {
        String valid = "{\"eventId\":\"a\",\"deviceId\":\"b\",\"latencyMs\":20}";
        for (String invalid : new String[]{valid + "{}", valid.replace("{", "{\"eventId\":\"x\","),
                valid.replace("{", "{\"extra\":0,"), valid.replace("\"b\"", "\"a/b\""),
                valid + " ".repeat(4096)}) {
            assertThatThrownBy(() -> parse(invalid)).isInstanceOf(RuntimeException.class);
        }
    }

    private Reading parse(String raw) {
        return Reading.parse(raw.getBytes(StandardCharsets.UTF_8));
    }
}
