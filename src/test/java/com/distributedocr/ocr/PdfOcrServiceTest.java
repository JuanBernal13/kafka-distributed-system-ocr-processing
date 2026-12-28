package com.distributedocr.ocr;

import org.apache.pdfbox.pdmodel.PDDocument;
import org.apache.pdfbox.pdmodel.PDPage;
import org.apache.pdfbox.pdmodel.PDPageContentStream;
import org.apache.pdfbox.pdmodel.font.PDType1Font;
import org.apache.pdfbox.pdmodel.font.Standard14Fonts;
import org.apache.pdfbox.pdmodel.graphics.image.LosslessFactory;
import org.apache.pdfbox.pdmodel.graphics.image.PDImageXObject;
import org.junit.jupiter.api.Test;

import java.awt.Color;
import java.awt.Font;
import java.awt.Graphics2D;
import java.awt.image.BufferedImage;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PdfOcrServiceTest {

    @Test
    void extractsTextLayerWithoutCallingTesseract() throws IOException {
        byte[] pdf = digitalPdf("Hola mundo");
        // A non-existent command proves the OCR fallback is not invoked when the page has a text layer.
        PdfOcrService service = new PdfOcrService("tesseract-must-not-run", "spa+eng");

        OcrResult result = service.ocr(UUID.randomUUID(), pdf);

        assertThat(result.pages()).hasSize(1);
        assertThat(result.pages().get(0).ocr()).isFalse();
        assertThat(result.pages().get(0).text()).contains("Hola mundo");
    }

    @Test
    void countsPagesAndProcessesASinglePage() throws IOException {
        byte[] pdf = digitalPdf(List.of("Pagina uno", "Pagina dos"));
        PdfOcrService service = new PdfOcrService("tesseract-must-not-run", "spa+eng");

        assertThat(service.countPages(pdf)).isEqualTo(2);
        OcrResult.Page page = service.ocrPage(pdf, 2);
        assertThat(page.page()).isEqualTo(2);
        assertThat(page.ocr()).isFalse();
        assertThat(page.text()).contains("Pagina dos");
    }

    @Test
    void fallsBackToTesseractForPagesWithoutTextLayer() throws IOException {
        byte[] pdf = imageOnlyPdf();
        PdfOcrService service = new PdfOcrService("tesseract-must-not-run", "spa+eng");

        assertThatThrownBy(() -> service.ocr(UUID.randomUUID(), pdf))
                .isInstanceOf(IOException.class);
    }

    private static byte[] digitalPdf(String text) throws IOException {
        return digitalPdf(List.of(text));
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

    private static byte[] imageOnlyPdf() throws IOException {
        BufferedImage image = new BufferedImage(200, 100, BufferedImage.TYPE_INT_RGB);
        Graphics2D graphics = image.createGraphics();
        graphics.setColor(Color.WHITE);
        graphics.fillRect(0, 0, 200, 100);
        graphics.setColor(Color.BLACK);
        graphics.setFont(new Font(Font.SANS_SERIF, Font.PLAIN, 24));
        graphics.drawString("Hola", 20, 60);
        graphics.dispose();

        try (PDDocument doc = new PDDocument(); ByteArrayOutputStream out = new ByteArrayOutputStream()) {
            PDPage page = new PDPage();
            doc.addPage(page);
            PDImageXObject pdImage = LosslessFactory.createFromImage(doc, image);
            try (PDPageContentStream content = new PDPageContentStream(doc, page)) {
                content.drawImage(pdImage, 50, 600, 200, 100);
            }
            doc.save(out);
            return out.toByteArray();
        }
    }
}
