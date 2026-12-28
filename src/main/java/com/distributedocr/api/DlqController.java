package com.distributedocr.api;

import com.distributedocr.dlq.DlqMessage;
import com.distributedocr.dlq.DlqService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

@RestController
@RequestMapping("/dlq")
public class DlqController {

    private final DlqService dlq;

    public DlqController(DlqService dlq) {
        this.dlq = dlq;
    }

    @GetMapping
    public List<DlqMessage> list() {
        return dlq.list();
    }
}
