package dev.rhp.marketdata.query;

import java.util.Map;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** Operational endpoints. Not routed through the gateway. */
@RestController
@RequestMapping("/admin")
class AdminController {

    private final ReadModelRebuilder rebuilder;
    private final String groupId;

    AdminController(ReadModelRebuilder rebuilder, @Value("${spring.kafka.consumer.group-id}") String groupId) {
        this.rebuilder = rebuilder;
        this.groupId = groupId;
    }

    @PostMapping("/read-model/rebuild")
    ResponseEntity<Map<String, String>> rebuild() {
        rebuilder.rebuild(groupId);
        return ResponseEntity.accepted().body(Map.of("status", "replaying"));
    }

    @ExceptionHandler(IllegalStateException.class)
    ResponseEntity<Map<String, String>> conflict(IllegalStateException e) {
        return ResponseEntity.status(HttpStatus.CONFLICT).body(Map.of("error", e.getMessage()));
    }
}
