package com.distributedocr.ocr;

import java.util.List;
import java.util.UUID;

public record OcrResult(UUID jobId, List<Page> pages) {

    public record Page(int page, boolean ocr, String text) {
    }
}
