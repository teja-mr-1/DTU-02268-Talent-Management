package dk.dtu.applications.api;

import dk.dtu.applications.camunda.CandidateMailbox;
import dk.dtu.applications.camunda.CandidateMailbox.Letter;
import dk.dtu.applications.flink.ApplicationInbox;
import dk.dtu.applications.model.EventType;
import dk.dtu.applications.model.HiringRequested;
import dk.dtu.applications.model.IntakeEvent;
import dk.dtu.applications.model.OfferResponse;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/** Admin start of the full professor hiring process, and the candidate side of its messages. */
@RestController
final class HiringController {
    private static final Logger log = LoggerFactory.getLogger(HiringController.class);
    private final ApplicationInbox inbox;
    private final CandidateMailbox mailbox;

    HiringController(ApplicationInbox inbox, CandidateMailbox mailbox) {
        this.inbox = inbox;
        this.mailbox = mailbox;
    }

    @PostMapping("/api/hiring")
    ResponseEntity<Map<String, String>> startHiring(@Valid @RequestBody HiringRequest request) {
        String hiringId = UUID.randomUUID().toString();
        String period = request.applicationPeriod() == null || request.applicationPeriod().isBlank()
            ? "P30D" : request.applicationPeriod().strip();
        inbox.offer(new IntakeEvent<>(EventType.HIRING_REQUESTED, new HiringRequested(hiringId, period)));
        log.info("Hiring requested hiringId={} applicationPeriod={}", hiringId, period);
        return ResponseEntity.accepted().body(Map.of("hiringId", hiringId, "applicationPeriod", period));
    }

    @GetMapping("/api/candidates/{name}/messages")
    List<Letter> messages(@PathVariable String name) { return mailbox.messagesFor(name.strip()); }

    @PostMapping("/api/offers/response")
    ResponseEntity<Void> respond(@Valid @RequestBody OfferAnswer answer) {
        inbox.offer(new IntakeEvent<>(EventType.OFFER_RESPONSE,
            new OfferResponse(answer.hiringId(), answer.candidate().strip(), answer.accepted())));
        log.info("Offer response hiringId={} accepted={}", answer.hiringId(), answer.accepted());
        return ResponseEntity.accepted().build();
    }

    /** ISO-8601 duration, e.g. P30D or PT2M. */
    record HiringRequest(@Pattern(regexp = "^\\s*$|^P(?=\\d|T\\d)(\\d+[YMWD])*(T(\\d+[HMS])+)?$") String applicationPeriod) {}

    record OfferAnswer(@NotBlank String hiringId, @NotBlank String candidate, @NotNull Boolean accepted) {}
}
