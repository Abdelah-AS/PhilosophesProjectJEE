package fr.master.philosophes.monitor;

import java.time.Duration;
import java.util.List;
import java.util.Objects;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestClient;

@Service
@ConditionalOnProperty(name = "demo.enabled", havingValue = "true")
class DemoService {
    enum Mode { INDEPENDENT, NAIVE, LOCKED }
    enum Condition { NORMAL, SLOW, UNAVAILABLE }
    enum KafkaAction { STOP, START }

    private final RestClient rest;
    private final String supervisor;
    private final List<String> philosophers;
    private final KafkaListenerEndpointRegistry listeners;
    private final MonitorState state;

    DemoService(RestClient.Builder builder,
                @Value("${demo.supervisor-url:http://localhost:8081}") String supervisor,
                @Value("${demo.philosopher-urls:http://localhost:8090,http://localhost:8091,http://localhost:8092,http://localhost:8093,http://localhost:8094}") List<String> philosophers,
                KafkaListenerEndpointRegistry listeners, MonitorState state) {
        var requests = new SimpleClientHttpRequestFactory();
        requests.setConnectTimeout(Duration.ofSeconds(2));
        requests.setReadTimeout(Duration.ofSeconds(25));
        this.rest = builder.requestFactory(requests).build();
        this.supervisor = supervisor;
        this.philosophers = philosophers;
        this.listeners = listeners;
        this.state = state;
    }

    synchronized void changeMode(Mode mode) {
        setSupervisor(Condition.NORMAL);
        for (String philosopher : philosophers) {
            rest.post().uri(philosopher + "/internal/demo/pause").retrieve().toBodilessEntity();
        }
        rest.post().uri(supervisor + "/admin/reset").retrieve().toBodilessEntity();
        for (String philosopher : philosophers) {
            rest.post().uri(philosopher + "/internal/demo/start?mode={mode}", mode)
                    .retrieve().toBodilessEntity();
        }
    }

    synchronized void setSupervisor(Condition condition) {
        int delay = condition == Condition.SLOW ? 3000 : 0;
        int failure = condition == Condition.UNAVAILABLE ? 100 : 0;
        rest.post().uri(supervisor + "/admin/chaos?delayMs={delay}&failRate={failure}", delay, failure)
                .retrieve().toBodilessEntity();
    }

    LockComparison compareLocks() {
        return rest.post().uri(supervisor + "/internal/demo/locks").retrieve().body(LockComparison.class);
    }

    synchronized KafkaStatus setKafka(KafkaAction action) {
        MessageListenerContainer listener = listener();
        if (action == KafkaAction.STOP && listener.isRunning()) {
            listener.stop();
            state.beginPause(System.currentTimeMillis());
        } else if (action == KafkaAction.START && !listener.isRunning()) {
            state.endPause(System.currentTimeMillis());
            listener.start();
        }
        return kafkaStatus();
    }

    KafkaStatus kafkaStatus() {
        MessageListenerContainer listener = listener();
        return new KafkaStatus(listener.isRunning(), state.pauseCaughtUp());
    }

    private MessageListenerContainer listener() {
        return Objects.requireNonNull(listeners.getListenerContainer("philosopher-events-listener"));
    }

    record KafkaStatus(boolean running, long caughtUp) {}
    record LockComparison(PairResult withoutLock, PairResult withLock) {}
    record PairResult(boolean p0, boolean p1) {}
}
