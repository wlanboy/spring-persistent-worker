package com.example.persistentworker.worker;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

class InstanceIdTests {

    @Test
    void usesConfiguredValue() {
        assertThat(InstanceId.resolve("  worker-0 ").value()).isEqualTo("worker-0");
    }

    @Test
    void fallsBackToHostname() {
        assertThat(InstanceId.resolve(" ").value()).isNotBlank();
    }

    @ParameterizedTest
    @ValueSource(strings = { "-start", "with space", "a/b", "ümlaut" })
    void rejectsInvalidIds(String value) {
        assertThatIllegalArgumentException().isThrownBy(() -> new InstanceId(value));
    }
}
