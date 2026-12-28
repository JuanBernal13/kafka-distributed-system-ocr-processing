package com.distributedocr.job;

import java.util.UUID;

/** Message published to {@code ocr.pages}: process a single page of a job. */
public record PageTask(UUID jobId, int page) {

    public String toMessage() {
        return jobId + ":" + page;
    }

    public static PageTask parse(String message) {
        String[] parts = message.split(":");
        if (parts.length != 2) {
            throw new IllegalArgumentException("Invalid page task: " + message);
        }
        return new PageTask(UUID.fromString(parts[0]), Integer.parseInt(parts[1]));
    }
}
