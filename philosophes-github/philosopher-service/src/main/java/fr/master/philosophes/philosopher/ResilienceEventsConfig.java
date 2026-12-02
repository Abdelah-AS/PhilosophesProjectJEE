package fr.master.philosophes.philosopher;

import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.github.resilience4j.retry.RetryRegistry;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Configuration;

/**
 * Rend visibles les mécanismes de résilience pendant la démo :
 *  - chaque nouvelle tentative du Retry est écrite dans les logs ;
 *  - chaque changement d'état du Circuit Breaker (CLOSED / OPEN / HALF_OPEN) est écrit dans les logs
 *    ET publié dans Kafka, pour que le moniteur l'affiche.
 *
 * Les « registry » sont créés par Resilience4j à partir de application.yml ;
 * on y récupère l'instance nommée « supervisor » pour s'abonner à ses événements.
 */
@Configuration
public class ResilienceEventsConfig {

    private static final Logger log = LoggerFactory.getLogger(ResilienceEventsConfig.class);

    private final CircuitBreakerRegistry cbRegistry;
    private final RetryRegistry retryRegistry;
    private final EventPublisher events;

    public ResilienceEventsConfig(CircuitBreakerRegistry cbRegistry, RetryRegistry retryRegistry,
                                  EventPublisher events) {
        this.cbRegistry = cbRegistry;
        this.retryRegistry = retryRegistry;
        this.events = events;
    }

    /** @PostConstruct : exécuté une fois, juste après la création de cet objet par Spring. */
    @PostConstruct
    void register() {
        cbRegistry.circuitBreaker(SupervisorClient.NAME).getEventPublisher()
                // changement d'état, ex. CLOSED -> OPEN
                .onStateTransition(e -> {
                    log.warn("[CIRCUIT BREAKER] {}", e.getStateTransition());
                    events.publish("CB_STATE", e.getStateTransition().getToState().name());
                })
                // appel refusé directement parce que le circuit est ouvert
                .onCallNotPermitted(e -> log.info("[CIRCUIT BREAKER] OPEN : appel bloque sans contacter le superviseur"));

        retryRegistry.retry(SupervisorClient.NAME).getEventPublisher()
                .onRetry(e -> {
                    String cause = e.getLastThrowable().getClass().getSimpleName();
                    log.info("[RETRY] tentative {} apres : {}", e.getNumberOfRetryAttempts(), cause);
                    events.publish("RETRY", "Nouvelle tentative " + e.getNumberOfRetryAttempts() + " après " + cause);
                });
    }
}
