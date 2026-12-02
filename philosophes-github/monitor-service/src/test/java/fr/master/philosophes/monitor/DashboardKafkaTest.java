package fr.master.philosophes.monitor;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.web.servlet.MockMvc;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

import static org.awaitility.Awaitility.await;
import static org.hamcrest.Matchers.containsString;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringBootTest(properties = "demo.enabled=true")
@AutoConfigureMockMvc
@EmbeddedKafka(kraft = true, partitions = 3, topics = "philosopher-events",
        bootstrapServersProperty = "spring.kafka.bootstrap-servers")
class DashboardKafkaTest {
    @Autowired MockMvc mvc;
    @Autowired KafkaTemplate<String, String> kafka;
    @Autowired MonitorState state;

    @Test
    void dashboardStopsAndRestartsActualKafkaConsumption() throws Exception {
        mvc.perform(get("/"))
                .andExpect(status().isOk())
                .andExpect(content().string(containsString("action=\"/api/demo/kafka/STOP\"")))
                .andExpect(content().string(containsString("action=\"/api/demo/locks\"")));
        mvc.perform(get("/demo.js")).andExpect(status().isOk());

        publish(1);
        await().atMost(Duration.ofSeconds(15)).until(() -> state.history("P0", 10).size() == 1);

        mvc.perform(post("/api/demo/kafka/STOP")).andExpect(status().isOk())
                .andExpect(jsonPath("$.running").value(false));
        publish(2);
        publish(3);
        assertEquals(1, state.history("P0", 10).size());

        mvc.perform(post("/api/demo/kafka/START")).andExpect(status().isOk())
                .andExpect(jsonPath("$.running").value(true));
        await().atMost(Duration.ofSeconds(15)).until(() -> state.pauseCaughtUp() == 2);
        mvc.perform(get("/api/history/P0/ordered")).andExpect(status().isOk())
                .andExpect(jsonPath("$[2].clock").value(3))
                .andExpect(jsonPath("$[2].caughtUp").value(true));
    }

    private void publish(int clock) throws Exception {
        String json = """
                {"philosopherId":"P0","index":0,"type":"HUNGRY","clock":%d,
                 "timestamp":%d,"mode":"INDEPENDENT","bootId":"test","detail":""}
                """.formatted(clock, System.currentTimeMillis());
        kafka.send("philosopher-events", "P0", json).get(10, TimeUnit.SECONDS);
    }
}
