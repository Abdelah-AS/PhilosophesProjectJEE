package fr.master.philosophes.monitor;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

/**
 * Copie de l'événement envoyé par philosopher-service (même champs, lus depuis le JSON de Kafka).
 * Chaque microservice a sa propre copie : ils ne partagent pas de code, seulement le format JSON.
 * ignoreUnknown : si le philosophe ajoute un champ un jour, le moniteur ne plante pas.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record PhilosopherEvent(
        String philosopherId,
        int index,
        String type,
        long clock,
        long timestamp,
        String mode,
        String bootId,
        String detail) {
}
