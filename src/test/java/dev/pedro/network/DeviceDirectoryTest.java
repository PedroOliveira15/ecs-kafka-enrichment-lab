package dev.pedro.network;

import java.net.URI;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DeviceDirectoryTest {
    @ParameterizedTest
    @ValueSource(strings = {
            "http://directory:8080", "http://other.invalid", "https://user@directory.invalid",
            "https://directory.invalid/a", "https://directory.invalid/?query=x", "https://directory.invalid/#x"
    })
    void rejectsUntrustedOriginsOutsideLocalTests(String origin) {
        assertThatThrownBy(() -> new DeviceDirectory(URI.create(origin), false))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void rejectsInvalidDevicePathsBeforeAnHttpCall() {
        try (var directory = new DeviceDirectory(URI.create("https://directory.invalid"), false)) {
            assertThatThrownBy(() -> directory.lookup("../admin"))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void rejectsMalformedDirectoryData() {
        assertThatThrownBy(() -> new Site("MG", "team with spaces")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new Site("MINAS", "NOC-SOUTH")).isInstanceOf(IllegalArgumentException.class);
    }
}
