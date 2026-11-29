package com.yourname.webhook.common;

import java.time.Instant;
import java.util.Map;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Setup smoke-test endpoint. Also shows whether Virtual Threads are active.
 * Safe to delete once real APIs exist.
 */
@RestController
public class PingController {

    @GetMapping("/api/v1/ping")
    public Map<String, Object> ping() {
        Thread t = Thread.currentThread();
        return Map.of(
                "status", "ok",
                "time", Instant.now().toString(),
                "javaVersion", System.getProperty("java.version"),
                "virtualThread", t.isVirtual(),
                "thread", t.toString());
    }
}
