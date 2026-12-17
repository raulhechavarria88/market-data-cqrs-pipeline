package dev.rhp.marketdata.ingest;

import java.util.List;
import java.util.Map;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

/**
 * Operational API for rejected records. A dead letter's id is its position in the topic,
 * {@code partition-offset}.
 */
@RestController
@RequestMapping("/admin/dead-letters")
class DeadLetterController {

    static final int MAX_LIMIT = 500;

    private final DeadLetters deadLetters;

    DeadLetterController(DeadLetters deadLetters) {
        this.deadLetters = deadLetters;
    }

    @GetMapping
    List<DeadLetters.Entry> latest(@RequestParam(defaultValue = "50") int limit) {
        if (limit < 1 || limit > MAX_LIMIT) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "limit must be between 1 and " + MAX_LIMIT);
        }
        return deadLetters.latest(limit);
    }

    @GetMapping("/{id}")
    DeadLetters.Entry one(@PathVariable String id) {
        return find(id);
    }

    /**
     * Sends the record back through validation. With a JSON body, that body replaces the original
     * payload (a corrected record); without one, the original is re-sent as it was.
     */
    @PostMapping(path = "/{id}/replay", consumes = {MediaType.APPLICATION_JSON_VALUE, MediaType.ALL_VALUE})
    ResponseEntity<Map<String, String>> replay(@PathVariable String id,
                                               @RequestBody(required = false) String correctedPayload) {
        var entry = find(id);
        var payload = correctedPayload == null || correctedPayload.isBlank() ? null : correctedPayload;
        var position = deadLetters.replay(entry, payload);
        return ResponseEntity.accepted().body(Map.of(
                "deadLetter", entry.id(),
                "replayedTo", "quotes.raw " + position,
                "payload", payload == null ? "original" : "corrected"));
    }

    private DeadLetters.Entry find(String id) {
        var parts = id.split("-", 2);
        try {
            int partition = Integer.parseInt(parts[0]);
            long offset = Long.parseLong(parts[1]);
            return deadLetters.find(partition, offset)
                    .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "No dead letter " + id));
        } catch (NumberFormatException | ArrayIndexOutOfBoundsException e) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Dead letter ids look like 0-42");
        }
    }
}
