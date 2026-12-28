package com.distributedocr.job;

import com.distributedocr.config.KafkaConfig;
import com.distributedocr.ocr.OcrResult;
import com.distributedocr.storage.S3Storage;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.mock.web.MockMultipartFile;
import org.springframework.web.server.ResponseStatusException;

import java.nio.charset.StandardCharsets;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class JobServiceTest {

    private static final byte[] PDF = "%PDF-1.7 fake".getBytes(StandardCharsets.US_ASCII);

    @Mock
    private JobRepository jobs;
    @Mock
    private JobPageRepository pages;
    @Mock
    private S3Storage storage;
    @Mock
    private KafkaTemplate<String, String> kafka;

    private final AtomicReference<Job> persisted = new AtomicReference<>();
    private final Map<Integer, JobPage> storedPages = new LinkedHashMap<>();
    private JobService service;

    @BeforeEach
    void setUp() {
        service = new JobService(jobs, pages, storage, kafka, new ObjectMapper());
        lenient().when(jobs.save(any(Job.class))).thenAnswer(invocation -> {
            Job job = invocation.getArgument(0);
            if (job.getId() == null) {
                job.setId(UUID.randomUUID());
            }
            persisted.set(job);
            return job;
        });
        lenient().when(jobs.findById(any(UUID.class)))
                .thenAnswer(invocation -> Optional.ofNullable(persisted.get()));
        lenient().when(jobs.findByIdForUpdate(any(UUID.class)))
                .thenAnswer(invocation -> Optional.ofNullable(persisted.get()));
        lenient().when(pages.findByJobIdAndPage(any(UUID.class), anyInt()))
                .thenAnswer(invocation -> Optional.ofNullable(storedPages.get(invocation.<Integer>getArgument(1))));
        lenient().when(pages.saveAndFlush(any(JobPage.class))).thenAnswer(invocation -> {
            JobPage page = invocation.getArgument(0);
            storedPages.put(page.getPage(), page);
            return page;
        });
        lenient().when(pages.countByJobId(any(UUID.class))).thenAnswer(invocation -> (long) storedPages.size());
        lenient().when(pages.findByJobIdOrderByPageAsc(any(UUID.class))).thenAnswer(invocation ->
                storedPages.values().stream().sorted(Comparator.comparingInt(JobPage::getPage)).toList());
    }

    @Test
    void submitRejectsNonPdf() {
        MockMultipartFile file = new MockMultipartFile("file", "nota.txt", "text/plain", "hola".getBytes());

        assertThatThrownBy(() -> service.submit(file))
                .isInstanceOf(ResponseStatusException.class)
                .satisfies(e -> assertThat(((ResponseStatusException) e).getStatusCode().value()).isEqualTo(400));
        verifyNoInteractions(jobs, pages, storage, kafka);
    }

    @Test
    void submitStoresPdfAndEnqueuesJob() throws Exception {
        MockMultipartFile file = new MockMultipartFile("file", "documento.pdf", "application/pdf", PDF);
        when(kafka.send(anyString(), anyString(), anyString()))
                .thenAnswer(invocation -> CompletableFuture.completedFuture(null));

        Job job = service.submit(file);

        assertThat(job.getId()).isNotNull();
        assertThat(job.getFilename()).isEqualTo("documento.pdf");
        assertThat(job.getStatus()).isEqualTo(JobStatus.QUEUED);
        assertThat(job.getCreatedAt()).isNotNull();
        assertThat(job.getUpdatedAt()).isNotNull();
        verify(storage).save(job.getId(), PDF);
        verify(kafka).send(KafkaConfig.JOBS_TOPIC, job.getId().toString(), job.getId().toString());
    }

    @Test
    void submitMarksJobFailedWhenKafkaIsUnavailable() {
        MockMultipartFile file = new MockMultipartFile("file", "documento.pdf", "application/pdf", PDF);
        when(kafka.send(anyString(), anyString(), anyString()))
                .thenAnswer(invocation -> CompletableFuture.failedFuture(new RuntimeException("broker down")));

        assertThatThrownBy(() -> service.submit(file))
                .isInstanceOf(ResponseStatusException.class)
                .satisfies(e -> assertThat(((ResponseStatusException) e).getStatusCode().value()).isEqualTo(503));
        assertThat(persisted.get().getStatus()).isEqualTo(JobStatus.FAILED);
        assertThat(persisted.get().getError()).contains("Could not enqueue job");
    }

    @Test
    void startPagesMarksJobProcessingAndSkipsFinishedJobs() {
        UUID id = UUID.randomUUID();
        Job job = Job.builder().id(id).status(JobStatus.QUEUED).build();
        persisted.set(job);

        assertThat(service.isActive(id)).isTrue();
        assertThat(service.startPages(id, 2)).isTrue();
        assertThat(job.getStatus()).isEqualTo(JobStatus.PROCESSING);
        assertThat(job.getPageCount()).isEqualTo(2);

        job.setStatus(JobStatus.DONE);
        assertThat(service.isActive(id)).isFalse();
        assertThat(service.startPages(id, 2)).isFalse();
    }

    @Test
    void enqueuePagesSendsOneTaskPerPage() throws Exception {
        UUID id = UUID.randomUUID();
        when(kafka.send(anyString(), anyString(), anyString()))
                .thenAnswer(invocation -> CompletableFuture.completedFuture(null));

        service.enqueuePages(id, 2);

        verify(kafka).send(KafkaConfig.PAGES_TOPIC, id.toString(), new PageTask(id, 1).toMessage());
        verify(kafka).send(KafkaConfig.PAGES_TOPIC, id.toString(), new PageTask(id, 2).toMessage());
    }

    @Test
    void savePageCompletesJobWhenAllPagesAreStored() {
        UUID id = UUID.randomUUID();
        Job job = Job.builder().id(id).status(JobStatus.PROCESSING).pageCount(2).build();
        persisted.set(job);

        service.savePage(id, new OcrResult.Page(1, false, "uno"));
        assertThat(job.getStatus()).isEqualTo(JobStatus.PROCESSING);
        assertThat(storedPages).hasSize(1);

        service.savePage(id, new OcrResult.Page(2, true, "dos"));
        assertThat(job.getStatus()).isEqualTo(JobStatus.DONE);
        assertThat(job.getPageCount()).isEqualTo(2);
        OcrResult result = service.result(job);
        assertThat(result.pages()).hasSize(2);
        assertThat(result.pages().get(1).text()).isEqualTo("dos");
        assertThat(result.pages().get(1).ocr()).isTrue();

        // Redelivery after completion is ignored.
        service.savePage(id, new OcrResult.Page(2, true, "cambiado"));
        assertThat(service.result(job).pages().get(1).text()).isEqualTo("dos");
    }

    @Test
    void failAndRetryRequeueFailedJob() throws Exception {
        UUID id = UUID.randomUUID();
        Job job = Job.builder().id(id).status(JobStatus.PROCESSING).pageCount(2).resultJson("x").build();
        persisted.set(job);
        when(kafka.send(anyString(), anyString(), anyString()))
                .thenAnswer(invocation -> CompletableFuture.completedFuture(null));

        service.fail(id, new IllegalStateException("boom"));
        assertThat(job.getStatus()).isEqualTo(JobStatus.FAILED);
        assertThat(job.getError()).isEqualTo("boom");

        Job retried = service.retry(id);
        assertThat(retried.getStatus()).isEqualTo(JobStatus.QUEUED);
        assertThat(retried.getError()).isNull();
        assertThat(retried.getResultJson()).isNull();
        assertThat(retried.getPageCount()).isZero();
        verify(pages).deleteByJobId(id);
        verify(kafka).send(KafkaConfig.JOBS_TOPIC, id.toString(), id.toString());
    }

    @Test
    void retryRejectsJobsThatAreNotFailed() {
        UUID id = UUID.randomUUID();
        persisted.set(Job.builder().id(id).status(JobStatus.DONE).build());

        assertThatThrownBy(() -> service.retry(id))
                .isInstanceOf(ResponseStatusException.class)
                .satisfies(e -> assertThat(((ResponseStatusException) e).getStatusCode().value()).isEqualTo(409));
        verifyNoInteractions(kafka);
    }

    @Test
    void getThrowsNotFoundForUnknownJob() {
        UUID id = UUID.randomUUID();
        when(jobs.findById(id)).thenReturn(Optional.empty());

        assertThatThrownBy(() -> service.get(id))
                .isInstanceOf(ResponseStatusException.class)
                .satisfies(e -> assertThat(((ResponseStatusException) e).getStatusCode().value()).isEqualTo(404));
    }
}
