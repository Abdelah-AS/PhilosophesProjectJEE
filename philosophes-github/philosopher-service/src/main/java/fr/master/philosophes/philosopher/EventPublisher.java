package fr.master.philosophes.philosopher;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Publie les événements du philosophe dans Kafka (TP3).
 *
 * Horloge logique locale : un compteur augmenté de 1 à chaque événement envoyé.
 * Les philosophes ne s'envoient pas de messages entre eux, donc l'horloge de Lamport
 * se réduit à ce simple compteur. Il suffit au moniteur pour remettre l'historique
 * de chaque philosophe dans l'ordre et repérer les événements manquants.
 */
@Component
public class EventPublisher {

    private static final Logger log = LoggerFactory.getLogger(EventPublisher.class);

    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper mapper;   // convertit un objet Java en JSON
    private final PhilosopherProperties props;

    /** 8 caractères aléatoires tirés une seule fois au démarrage : identifient « ce lancement-ci ». */
    private final String bootId = UUID.randomUUID().toString().substring(0, 8);
    /** Horloge logique. AtomicLong car plusieurs threads peuvent publier en même temps. */
    private final AtomicLong clock = new AtomicLong();

    public EventPublisher(KafkaTemplate<String, String> kafka, ObjectMapper mapper, PhilosopherProperties props) {
        this.kafka = kafka;
        this.mapper = mapper;
        this.props = props;
    }

    /**
     * Crée l'événement (avec la prochaine valeur de l'horloge) et l'envoie dans Kafka.
     * Si Kafka est arrêté, on écrit juste un avertissement : le philosophe continue à vivre.
     */
    public synchronized PhilosopherEvent publish(String type, String detail) {
        PhilosopherEvent event = new PhilosopherEvent(
                props.id(), props.getIndex(), type, clock.incrementAndGet(),
                System.currentTimeMillis(), props.getMode().name(), bootId, detail);
        log.info("[EVENT] {} #{} {} {}", event.philosopherId(), event.clock(), type, detail == null ? "" : detail);
        try {
            String json = mapper.writeValueAsString(event);
            // Clé = id du philosophe : tous ses événements vont dans la même partition,
            // et Kafka garantit l'ordre à l'intérieur d'une partition.
            kafka.send(props.getTopic(), props.id(), json)
                    .whenComplete((result, ex) -> {
                        // send() est asynchrone : on apprend ici, plus tard, si l'envoi a échoué
                        if (ex != null) {
                            log.warn("Kafka indisponible, evenement #{} non publie : {}", event.clock(), ex.getMessage());
                        }
                    });
        } catch (Exception e) {
            log.warn("Envoi Kafka impossible pour #{} : {}", event.clock(), e.getMessage());
        }
        return event;
    }

    /** Valeur actuelle de l'horloge (affichée par /status). */
    public long currentClock() {
        return clock.get();
    }

    public String bootId() {
        return bootId;
    }
}
