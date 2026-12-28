package com.distributedocr.dlq;

public record DlqMessage(int partition, long offset, String key, String value) {
}
