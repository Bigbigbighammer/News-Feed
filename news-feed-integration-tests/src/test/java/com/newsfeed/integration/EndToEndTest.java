package com.newsfeed.integration;

import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.assertThat;

class EndToEndTest {

    @Test
    void projectModulesShouldCompile() {
        // Sanity test: verifies the test module itself is set up correctly
        assertThat(true).isTrue();
    }
}
