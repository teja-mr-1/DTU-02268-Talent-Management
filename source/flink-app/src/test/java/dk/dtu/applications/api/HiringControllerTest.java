package dk.dtu.applications.api;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dk.dtu.applications.camunda.CandidateMailbox;
import dk.dtu.applications.flink.ApplicationInbox;
import dk.dtu.applications.model.EventType;
import dk.dtu.applications.model.OfferResponse;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import static org.junit.jupiter.api.Assertions.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/** Goes through Spring MVC's request mapping, so argument binding (e.g. @PathVariable names) is exercised. */
class HiringControllerTest {
    @Test void candidateMessagesAndOfferResponsesBindThroughSpringMvc() throws Exception {
        var mailbox = new CandidateMailbox();
        var inbox = new ApplicationInbox();
        mailbox.deliver(1, "Ada Lovelace", "h-1", "offer", "Offer");
        MockMvc mvc = MockMvcBuilders.standaloneSetup(new HiringController(inbox, mailbox)).build();

        String body = mvc.perform(get("/api/candidates/ada lovelace/messages"))
            .andExpect(status().isOk())
            .andReturn().getResponse().getContentAsString();
        JsonNode letters = new ObjectMapper().readTree(body);
        assertEquals(1, letters.size());
        assertEquals("h-1", letters.get(0).get("hiringId").asText());
        assertEquals("offer", letters.get(0).get("kind").asText());

        mvc.perform(post("/api/offers/response").contentType(MediaType.APPLICATION_JSON)
                .content("{\"hiringId\":\"h-1\",\"candidate\":\"Ada Lovelace\",\"accepted\":true}"))
            .andExpect(status().isAccepted());
        OfferResponse response = inbox.poll(EventType.OFFER_RESPONSE, OfferResponse.class);
        assertTrue(response.accepted);
        assertEquals("Ada Lovelace", response.candidate);
    }
}
