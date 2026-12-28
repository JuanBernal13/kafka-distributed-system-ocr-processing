package com.distributedocr.job;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Component;

/** Exposes {@code ocr_jobs{status="..."}} to Prometheus: current number of jobs per status. */
@Component
public class JobsMetrics {

    public JobsMetrics(MeterRegistry registry, JobRepository jobs) {
        for (JobStatus status : JobStatus.values()) {
            Gauge.builder("ocr.jobs", jobs, repo -> repo.countByStatus(status))
                    .tag("status", status.name())
                    .description("Number of OCR jobs by status")
                    .register(registry);
        }
    }
}
