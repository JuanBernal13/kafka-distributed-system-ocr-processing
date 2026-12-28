package com.distributedocr.job;

import com.distributedocr.config.KafkaConfig;
import com.distributedocr.ocr.OcrResult;
import com.distributedocr.storage.S3Storage;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.multipart.MultipartFile;
import org.springframework.web.server.ResponseStatusException;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

@Service
public class JobService {

    private static final int MAX_ERROR_LENGTH = 4000;
    private static final long SEND_TIMEOUT_SECONDS = 10;

    private final JobRepository jobs;
    private final JobPageRepository pages;
    private final S3Storage storage;
    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper mapper;

    public JobService(JobRepository jobs, JobPageRepository pages, S3Storage storage,
                      KafkaTemplate<String, String> kafka, ObjectMapper mapper) {
        this.jobs = jobs;
        this.pages = pages;
        this.storage = storage;
        this.kafka = kafka;
        this.mapper = mapper;
    }

    public Job submit(MultipartFile file) throws IOException {
        byte[] bytes = file.getBytes();
        if (!isPdf(bytes)) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "File is not a PDF");
        }

        Instant now = Instant.now();
        Job job = Job.builder()
                .filename(file.getOriginalFilename())
                .status(JobStatus.QUEUED)
                .createdAt(now)
                .updatedAt(now)
                .build();
        jobs.save(job);

        try {
            storage.save(job.getId(), bytes);
        } catch (RuntimeException e) {
            fail(job.getId(), e);
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Storage unavailable");
        }
        enqueue(job.getId());
        return job;
    }

    public Job get(UUID id) {
        return jobs.findById(id)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Job not found"));
    }

    public OcrResult result(Job job) {
        try {
            return mapper.readValue(job.getResultJson(), OcrResult.class);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Corrupt result for job " + job.getId(), e);
        }
    }

    public boolean isActive(UUID id) {
        return jobs.findById(id)
                .map(job -> job.getStatus() != JobStatus.DONE)
                .orElse(false);
    }

    /** Marks the job PROCESSING and fixes its page count before fanning out page tasks. */
    public boolean startPages(UUID id, int pageCount) {
        return jobs.findById(id)
                .filter(job -> job.getStatus() != JobStatus.DONE)
                .map(job -> {
                    job.setStatus(JobStatus.PROCESSING);
                    job.setPageCount(pageCount);
                    job.setError(null);
                    job.setUpdatedAt(Instant.now());
                    jobs.save(job);
                    return true;
                })
                .orElse(false);
    }

    public void enqueuePages(UUID id, int pageCount) {
        try {
            for (int page = 1; page <= pageCount; page++) {
                kafka.send(KafkaConfig.PAGES_TOPIC, id.toString(), new PageTask(id, page).toMessage())
                        .get(SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while enqueuing pages for job " + id, e);
        } catch (Exception e) {
            throw new IllegalStateException("Could not enqueue pages for job " + id, e);
        }
    }

    /** Stores one page result; the last page completes the job. The job row lock serializes page completion. */
    @Transactional
    public void savePage(UUID jobId, OcrResult.Page result) {
        Job job = jobs.findByIdForUpdate(jobId).orElse(null);
        if (job == null || job.getStatus() == JobStatus.DONE) {
            return;
        }

        JobPage page = pages.findByJobIdAndPage(jobId, result.page())
                .orElseGet(() -> JobPage.builder().jobId(jobId).page(result.page()).build());
        page.setOcr(result.ocr());
        page.setText(result.text());
        pages.saveAndFlush(page);

        if (pages.countByJobId(jobId) < job.getPageCount()) {
            return;
        }
        List<OcrResult.Page> all = pages.findByJobIdOrderByPageAsc(jobId).stream()
                .map(p -> new OcrResult.Page(p.getPage(), p.isOcr(), p.getText()))
                .toList();
        completeJob(job, new OcrResult(jobId, all));
    }

    public void complete(UUID id, OcrResult result) {
        jobs.findById(id).ifPresent(job -> completeJob(job, result));
    }

    public void fail(UUID id, Throwable error) {
        jobs.findById(id).ifPresent(job -> {
            String message = error.getMessage() != null ? error.getMessage() : error.getClass().getSimpleName();
            job.setStatus(JobStatus.FAILED);
            job.setError(message.length() > MAX_ERROR_LENGTH ? message.substring(0, MAX_ERROR_LENGTH) : message);
            job.setUpdatedAt(Instant.now());
            jobs.save(job);
        });
    }

    /** Re-runs a FAILED job from scratch: clears its pages and publishes it again to {@code ocr.jobs}. */
    public Job retry(UUID id) {
        Job job = get(id);
        if (job.getStatus() != JobStatus.FAILED) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Only FAILED jobs can be retried");
        }
        pages.deleteByJobId(id);
        job.setStatus(JobStatus.QUEUED);
        job.setPageCount(0);
        job.setError(null);
        job.setResultJson(null);
        job.setUpdatedAt(Instant.now());
        jobs.save(job);
        enqueue(id);
        return job;
    }

    private void enqueue(UUID id) {
        try {
            kafka.send(KafkaConfig.JOBS_TOPIC, id.toString(), id.toString())
                    .get(SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw enqueueFailed(id);
        } catch (Exception e) {
            throw enqueueFailed(id);
        }
    }

    private ResponseStatusException enqueueFailed(UUID id) {
        fail(id, new IllegalStateException("Could not enqueue job"));
        return new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Queue unavailable");
    }

    private void completeJob(Job job, OcrResult result) {
        try {
            job.setResultJson(mapper.writeValueAsString(result));
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Cannot serialize result", e);
        }
        job.setStatus(JobStatus.DONE);
        job.setPageCount(result.pages().size());
        job.setError(null);
        job.setUpdatedAt(Instant.now());
        jobs.save(job);
    }

    private static boolean isPdf(byte[] bytes) {
        return bytes.length >= 5 && new String(bytes, 0, 5, StandardCharsets.US_ASCII).equals("%PDF-");
    }
}
