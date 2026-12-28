package com.distributedocr.worker;

import com.distributedocr.config.KafkaConfig;
import com.distributedocr.job.JobService;
import com.distributedocr.ocr.OcrResult;
import com.distributedocr.ocr.PdfOcrService;
import com.distributedocr.storage.S3Storage;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.util.List;
import java.util.UUID;

/** Splits a job into one {@code ocr.pages} message per page. */
@Component
public class JobConsumer {

    private final JobService jobs;
    private final S3Storage storage;
    private final PdfOcrService ocr;

    public JobConsumer(JobService jobs, S3Storage storage, PdfOcrService ocr) {
        this.jobs = jobs;
        this.storage = storage;
        this.ocr = ocr;
    }

    @KafkaListener(topics = KafkaConfig.JOBS_TOPIC, groupId = "${app.worker.group:ocr-workers}",
            autoStartup = "${app.worker.enabled:true}")
    public void onJob(String jobId) throws IOException {
        UUID id = UUID.fromString(jobId);
        // Idempotency for at-least-once delivery: skip jobs already completed.
        if (!jobs.isActive(id)) {
            return;
        }
        int pageCount = ocr.countPages(storage.read(id));
        if (!jobs.startPages(id, pageCount)) {
            return;
        }
        if (pageCount == 0) {
            jobs.complete(id, new OcrResult(id, List.of()));
            return;
        }
        jobs.enqueuePages(id, pageCount);
    }
}
