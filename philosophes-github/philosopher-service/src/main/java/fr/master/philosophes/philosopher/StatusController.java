package fr.master.philosophes.philosopher;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * GET /status : état du philosophe à l'instant présent (pratique pendant la démo).
 * Sert aussi à prouver qu'un philosophe reste vivant quand le superviseur est arrêté.
 */
@RestController
public class StatusController {

    private final PhilosopherProperties props;
    private final PhilosopherEngine engine;
    private final SupervisorClient supervisor;
    private final EventPublisher events;
    private final CircuitBreakerRegistry registry;

    public StatusController(PhilosopherProperties props, PhilosopherEngine engine, SupervisorClient supervisor,
                            EventPublisher events, CircuitBreakerRegistry registry) {
        this.props = props;
        this.engine = engine;
        this.supervisor = supervisor;
        this.events = events;
        this.registry = registry;
    }

    @GetMapping("/status")
    public Map<String, Object> status() {
        CircuitBreaker cb = registry.circuitBreaker(SupervisorClient.NAME);
        // LinkedHashMap : garde l'ordre d'insertion, le JSON est plus lisible
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", props.id());
        m.put("mode", props.getMode());
        m.put("state", engine.state());
        m.put("waitingFor", engine.waitingFor());
        m.put("heldForks", engine.held());
        m.put("meals", engine.meals());
        m.put("logicalClock", events.currentClock());
        m.put("bootId", events.bootId());
        m.put("circuitBreaker", cb.getState().name());
        m.put("cbFailureRate", cb.getMetrics().getFailureRate()); // -1 tant qu'il n'y a pas assez d'appels
        m.put("fallbacks", supervisor.fallbackCount());
        m.put("lastFallback", supervisor.lastFallback());
        m.put("forksInDoubt", supervisor.forksInDoubt());
        return m;
    }
}
