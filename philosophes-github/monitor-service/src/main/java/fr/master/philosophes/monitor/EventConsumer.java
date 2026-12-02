package fr.master.philosophes.monitor;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.ConsumerSeekAware;
import org.springframework.stereotype.Component;

import java.util.Map;

/**
 * Consommateur Kafka (TP3).
 *
 * Le moniteur utilise toujours le même groupe de consommateurs (« monitor-service »).
 * Kafka retient pour ce groupe jusqu'où il a lu (les « offsets »). Donc si on arrête le moniteur
 * puis qu'on le relance, il reprend là où il s'était arrêté et reçoit tous les événements
 * publiés pendant son absence.
 *
 * Option monitor.replay-from-beginning=true : relire tout le topic depuis le début au démarrage.
 */
@Component
public class EventConsumer implements ConsumerSeekAware {

    private static final Logger log = LoggerFactory.getLogger(EventConsumer.class);

    private final MonitorState state;
    private final ObjectMapper mapper;    // convertit le JSON en objet Java
    private final boolean replayFromBeginning;

    public EventConsumer(MonitorState state, ObjectMapper mapper,
                         @Value("${monitor.replay-from-beginning:false}") boolean replayFromBeginning) {
        this.state = state;
        this.mapper = mapper;
        this.replayFromBeginning = replayFromBeginning;
    }

    /** Appelée par Spring Kafka pour chaque message reçu sur le topic. */
    @KafkaListener(id = "philosopher-events-listener", topics = "${monitor.topic}", groupId = "${spring.kafka.consumer.group-id}")
    public void onMessage(String json) {
        try {
            PhilosopherEvent e = mapper.readValue(json, PhilosopherEvent.class);
            state.onEvent(e, System.currentTimeMillis());
        } catch (Exception ex) {
            // Un message illisible est ignoré : il ne doit pas bloquer la lecture des suivants.
            log.warn("Message ignore (JSON invalide) : {}", json);
        }
    }

    /** Appelée quand Kafka attribue des partitions au moniteur (au démarrage). */
    @Override
    public void onPartitionsAssigned(Map<TopicPartition, Long> assignments, ConsumerSeekCallback callback) {
        if (replayFromBeginning) {
            log.info("Relecture complete du topic depuis le debut");
            callback.seekToBeginning(assignments.keySet());
        } else {
            log.info("Reprise a partir des offsets commites : {}", assignments.keySet());
        }
    }
}
