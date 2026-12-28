package com.distributedocr.ocr;

import org.apache.pdfbox.Loader;
import org.apache.pdfbox.pdmodel.PDDocument;
import org.apache.pdfbox.rendering.ImageType;
import org.apache.pdfbox.rendering.PDFRenderer;
import org.apache.pdfbox.text.PDFTextStripper;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import javax.imageio.ImageIO;
import java.awt.image.BufferedImage;
import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

@Service
public class PdfOcrService {

    private static final int OCR_DPI = 300;
    private static final long TESSERACT_TIMEOUT_SECONDS = 120;

    private final String tesseractCmd;
    private final String tesseractLang;

    public PdfOcrService(@Value("${app.tesseract-cmd:tesseract}") String tesseractCmd,
                         @Value("${app.tesseract-lang:spa+eng}") String tesseractLang) {
        this.tesseractCmd = tesseractCmd;
        this.tesseractLang = tesseractLang;
    }

    public int countPages(byte[] pdf) throws IOException {
        try (PDDocument doc = Loader.loadPDF(pdf)) {
            return doc.getNumberOfPages();
        }
    }

    public OcrResult.Page ocrPage(byte[] pdf, int page) throws IOException {
        try (PDDocument doc = Loader.loadPDF(pdf)) {
            return processPage(doc, page);
        }
    }

    public OcrResult ocr(UUID jobId, byte[] pdf) throws IOException {
        try (PDDocument doc = Loader.loadPDF(pdf)) {
            int pageCount = doc.getNumberOfPages();
            List<OcrResult.Page> pages = new ArrayList<>(pageCount);
            for (int page = 1; page <= pageCount; page++) {
                pages.add(processPage(doc, page));
            }
            return new OcrResult(jobId, pages);
        }
    }

    private OcrResult.Page processPage(PDDocument doc, int page) throws IOException {
        String text = extractTextLayer(doc, page);
        boolean usedOcr = false;
        if (text.isBlank()) {
            text = ocrPage(doc, page);
            usedOcr = true;
        }
        return new OcrResult.Page(page, usedOcr, text);
    }

    private String extractTextLayer(PDDocument doc, int page) throws IOException {
        PDFTextStripper stripper = new PDFTextStripper();
        stripper.setSortByPosition(true);
        stripper.setStartPage(page);
        stripper.setEndPage(page);
        return stripper.getText(doc).trim();
    }

    private String ocrPage(PDDocument doc, int page) throws IOException {
        BufferedImage image = new PDFRenderer(doc).renderImageWithDPI(page - 1, OCR_DPI, ImageType.RGB);
        Path png = Files.createTempFile("ocr-page-", ".png");
        try {
            ImageIO.write(image, "png", png.toFile());
            return runTesseract(png.toFile());
        } finally {
            Files.deleteIfExists(png);
        }
    }

    private String runTesseract(File image) throws IOException {
        Process process = new ProcessBuilder(
                tesseractCmd, image.getAbsolutePath(), "stdout", "-l", tesseractLang)
                .start();
        try {
            String stdout = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            String stderr = new String(process.getErrorStream().readAllBytes(), StandardCharsets.UTF_8);
            if (!process.waitFor(TESSERACT_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                process.destroyForcibly();
                throw new IOException("Tesseract timed out");
            }
            if (process.exitValue() != 0) {
                throw new IOException("Tesseract failed (" + process.exitValue() + "): " + stderr.trim());
            }
            return stdout.trim();
        } catch (InterruptedException e) {
            process.destroyForcibly();
            Thread.currentThread().interrupt();
            throw new IOException("OCR interrupted", e);
        }
    }
}
