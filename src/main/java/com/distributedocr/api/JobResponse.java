package com.distributedocr.api;

import com.distributedocr.job.Job;
import com.distributedocr.job.JobStatus;

import java.time.Instant;
import java.util.UUID;

public record JobResponse(UUID id, String filename, JobStatus status, int pageCount,
                          String error, Instant createdAt, Instant updatedAt) {

    public static JobResponse from(Job job) {
        return new JobResponse(job.getId(), job.getFilename(), job.getStatus(), job.getPageCount(),
                job.getError(), job.getCreatedAt(), job.getUpdatedAt());
    }
}
