package com.distributedocr.worker;

import com.distributedocr.config.KafkaConfig;
import com.distributedocr.job.JobService;
import com.distributedocr.job.PageTask;
import com.distributedocr.ocr.OcrResult;
import com.distributedocr.ocr.PdfOcrService;
import com.distributedocr.storage.S3Storage;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.io.IOException;

@Component
public class PageConsumer {

    private final JobService jobs;
    private final S3Storage storage;
    private final PdfOcrService ocr;

    public PageConsumer(JobService jobs, S3Storage storage, PdfOcrService ocr) {
        this.jobs = jobs;
        this.storage = storage;
        this.ocr = ocr;
    }

    @KafkaListener(topics = KafkaConfig.PAGES_TOPIC, groupId = "${app.worker.pages-group:ocr-page-workers}",
            autoStartup = "${app.worker.enabled:true}")
    public void onPage(String message) throws IOException {
        PageTask task = PageTask.parse(message);
        // Idempotency for at-least-once delivery: skip pages of finished jobs.
        if (!jobs.isActive(task.jobId())) {
            return;
        }
        OcrResult.Page page = ocr.ocrPage(storage.read(task.jobId()), task.page());
        jobs.savePage(task.jobId(), page);
    }
}
