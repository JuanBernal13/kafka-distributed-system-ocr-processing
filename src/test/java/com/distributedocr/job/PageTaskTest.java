package com.distributedocr.job;

import org.junit.jupiter.api.Test;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PageTaskTest {

    @Test
    void roundTripsThroughItsMessageFormat() {
        PageTask task = new PageTask(UUID.randomUUID(), 3);

        assertThat(PageTask.parse(task.toMessage())).isEqualTo(task);
    }

    @Test
    void rejectsInvalidMessages() {
        assertThatThrownBy(() -> PageTask.parse("not-a-task"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> PageTask.parse(UUID.randomUUID() + ":x"))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
