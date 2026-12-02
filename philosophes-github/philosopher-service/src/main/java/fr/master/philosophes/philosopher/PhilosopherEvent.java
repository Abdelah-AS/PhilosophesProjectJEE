package fr.master.philosophes.philosopher;

/**
 * Événement envoyé dans Kafka (topic « philosopher-events »), converti en JSON.
 * Un record Java = une classe immuable avec constructeur, getters, equals et toString générés.
 *
 * @param philosopherId identifiant, ex. "P2" (sert aussi de clé Kafka -> ordre garanti pour ce philosophe)
 * @param index         numéro du philosophe (2 pour P2), utilisé par la page du moniteur
 * @param type          HUNGRY, EATING, DONE (+ FORK_ACQUIRED, FORK_RELEASED, FALLBACK, CB_STATE)
 * @param clock         horloge logique LOCALE au philosophe : 1, 2, 3... (+1 à chaque événement)
 * @param timestamp     heure réelle d'émission (ms), seulement pour l'affichage
 * @param mode          INDEPENDENT, NAIVE ou LOCKED
 * @param bootId        identifiant de ce démarrage : si le philosophe redémarre, il change,
 *                      et le moniteur sait que l'horloge est repartie de 1
 * @param detail        texte libre (fourchettes concernées, cause d'un fallback...)
 */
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
