package com.distributedocr;

import com.distributedocr.api.JobResponse;
import com.distributedocr.job.JobStatus;
import com.distributedocr.ocr.OcrResult;
import com.distributedocr.storage.S3Storage;
import org.apache.pdfbox.pdmodel.PDDocument;
import org.apache.pdfbox.pdmodel.PDPage;
import org.apache.pdfbox.pdmodel.PDPageContentStream;
import org.apache.pdfbox.pdmodel.font.PDType1Font;
import org.apache.pdfbox.pdmodel.font.Standard14Fonts;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.core.io.ByteArrayResource;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.util.LinkedMultiValueMap;
import org.springframework.util.MultiValueMap;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.when;

/**
 * End-to-end test: needs Postgres and Kafka reachable on localhost (5432, 9092),
 * which is what the CI workflow provides. S3 is replaced by an in-memory mock
 * so no LocalStack/AWS is needed.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class OcrFlowIT {

    @Autowired
    private TestRestTemplate rest;

    @MockitoBean
    private S3Storage storage;

    private final Map<UUID, byte[]> pdfs = new ConcurrentHashMap<>();

    @BeforeEach
    void stubStorage() {
        doAnswer(invocation -> {
            pdfs.put(invocation.getArgument(0), invocation.getArgument(1));
            return null;
        }).when(storage).save(any(UUID.class), any(byte[].class));
        when(storage.read(any(UUID.class))).thenAnswer(invocation -> pdfs.get(invocation.getArgument(0)));
    }

    @Test
    void processesUploadedPdfEndToEnd() throws IOException, InterruptedException {
        byte[] pdf = digitalPdf(List.of("Hola mundo", "Segunda pagina"));

        ResponseEntity<JobResponse> submitted = rest.postForEntity("/jobs", multipart("documento.pdf", pdf), JobResponse.class);
        assertThat(submitted.getStatusCode().value()).isEqualTo(202);
        assertThat(submitted.getBody()).isNotNull();
        assertThat(submitted.getBody().status()).isEqualTo(JobStatus.QUEUED);

        String id = submitted.getBody().id().toString();
        JobResponse status = awaitFinished(id);

        assertThat(status.status()).isEqualTo(JobStatus.DONE);
        assertThat(status.pageCount()).isEqualTo(2);
        assertThat(status.error()).isNull();

        ResponseEntity<OcrResult> result = rest.getForEntity("/jobs/" + id + "/result", OcrResult.class);
        assertThat(result.getStatusCode().value()).isEqualTo(200);
        assertThat(result.getBody()).isNotNull();
        assertThat(result.getBody().pages()).hasSize(2);
        assertThat(result.getBody().pages().get(0).ocr()).isFalse();
        assertThat(result.getBody().pages().get(0).text()).contains("Hola mundo");
        assertThat(result.getBody().pages().get(1).text()).contains("Segunda pagina");
    }

    @Test
    void rejectsNonPdfAndReturnsNotFoundForUnknownJob() {
        ResponseEntity<String> bad = rest.postForEntity("/jobs", multipart("nota.txt", "hola".getBytes()), String.class);
        assertThat(bad.getStatusCode().value()).isEqualTo(400);

        ResponseEntity<String> missing = rest.getForEntity("/jobs/" + UUID.randomUUID(), String.class);
        assertThat(missing.getStatusCode().value()).isEqualTo(404);
    }

    private JobResponse awaitFinished(String id) throws InterruptedException {
        Instant deadline = Instant.now().plus(Duration.ofSeconds(60));
        JobResponse status = null;
        while (Instant.now().isBefore(deadline)) {
            status = rest.getForObject("/jobs/" + id, JobResponse.class);
            if (status != null && (status.status() == JobStatus.DONE || status.status() == JobStatus.FAILED)) {
                return status;
            }
            Thread.sleep(500);
        }
        return status;
    }

    private static HttpEntity<MultiValueMap<String, Object>> multipart(String filename, byte[] content) {
        MultiValueMap<String, Object> body = new LinkedMultiValueMap<>();
        body.add("file", new ByteArrayResource(content) {
            @Override
            public String getFilename() {
                return filename;
            }
        });
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.MULTIPART_FORM_DATA);
        return new HttpEntity<>(body, headers);
    }

    private static byte[] digitalPdf(List<String> pageTexts) throws IOException {
        try (PDDocument doc = new PDDocument(); ByteArrayOutputStream out = new ByteArrayOutputStream()) {
            for (String text : pageTexts) {
                PDPage page = new PDPage();
                doc.addPage(page);
                try (PDPageContentStream content = new PDPageContentStream(doc, page)) {
                    content.beginText();
                    content.setFont(new PDType1Font(Standard14Fonts.FontName.HELVETICA), 12);
                    content.newLineAtOffset(72, 700);
                    content.showText(text);
                    content.endText();
                }
            }
            doc.save(out);
            return out.toByteArray();
        }
    }
}
