package com.distributedocr.api;

import com.distributedocr.job.Job;
import com.distributedocr.job.JobService;
import com.distributedocr.job.JobStatus;
import com.distributedocr.ocr.OcrResult;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.multipart.MultipartFile;
import org.springframework.web.server.ResponseStatusException;

import java.io.IOException;
import java.util.UUID;

@RestController
@RequestMapping("/jobs")
public class JobController {

    private final JobService jobs;

    public JobController(JobService jobs) {
        this.jobs = jobs;
    }

    @PostMapping(consumes = MediaType.MULTIPART_FORM_DATA_VALUE)
    public ResponseEntity<JobResponse> submit(@RequestParam("file") MultipartFile file) throws IOException {
        Job job = jobs.submit(file);
        return ResponseEntity.accepted().body(JobResponse.from(job));
    }

    @GetMapping("/{id}")
    public JobResponse get(@PathVariable UUID id) {
        return JobResponse.from(jobs.get(id));
    }

    @GetMapping("/{id}/result")
    public OcrResult result(@PathVariable UUID id) {
        Job job = jobs.get(id);
        if (job.getStatus() != JobStatus.DONE) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Job not finished: " + job.getStatus());
        }
        return jobs.result(job);
    }

    @PostMapping("/{id}/retry")
    public ResponseEntity<JobResponse> retry(@PathVariable UUID id) {
        return ResponseEntity.accepted().body(JobResponse.from(jobs.retry(id)));
    }
}
