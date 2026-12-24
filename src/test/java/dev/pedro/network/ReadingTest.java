package dev.pedro.network;

import java.nio.charset.StandardCharsets;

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
        assertThat(reading.status()).isEqualTo("DEGRADED");
        assertThat(new Reading("x", "a", 249).status()).isEqualTo("HEALTHY");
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
