package com.newsfeed.common.dto;

import org.junit.jupiter.api.Test;
import jakarta.validation.Validation;
import jakarta.validation.Validator;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class PostRequestTest {
    private final Validator validator = Validation.buildDefaultValidatorFactory().getValidator();

    @Test
    void shouldPassWithValidContent() {
        PostRequest req = new PostRequest("hello world", List.of("key1.jpg"), "public");
        var violations = validator.validate(req);
        assertThat(violations).isEmpty();
    }

    @Test
    void shouldFailOnEmptyContent() {
        PostRequest req = new PostRequest("", List.of(), "public");
        var violations = validator.validate(req);
        assertThat(violations).isNotEmpty();
    }

    @Test
    void shouldFailOnContentExceedingMaxLength() {
        String longContent = "a".repeat(5001);
        PostRequest req = new PostRequest(longContent, List.of(), "public");
        var violations = validator.validate(req);
        assertThat(violations).isNotEmpty();
    }

    @Test
    void shouldDefaultVisibilityToPublic() {
        PostRequest req = new PostRequest();
        assertThat(req.getVisibility()).isEqualTo("public");
    }
}
