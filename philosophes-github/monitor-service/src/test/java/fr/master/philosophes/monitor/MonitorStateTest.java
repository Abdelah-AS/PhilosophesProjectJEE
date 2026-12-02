package fr.master.philosophes.monitor;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests unitaires du moniteur : on envoie des événements « à la main » à MonitorState
 * (sans Kafka) et on vérifie ce qu'il en déduit : état, repas, trous, doublons, interblocage...
 *
 * Les temps sont des nombres choisis (START = 1 000 000 ms) et non l'heure réelle,
 * ce qui rend les tests reproductibles.
 */
class MonitorStateTest {

    static final long START = 1_000_000L;
    MonitorState state;

    @BeforeEach
    void setUp() {
        state = new MonitorState(START);
    }

    /** Crée un événement en précisant tous les champs. */
    static PhilosopherEvent ev(String id, int idx, String type, long clock, long ts, String mode, String boot, String detail) {
        return new PhilosopherEvent(id, idx, type, clock, ts, mode, boot, detail);
    }

    /** Version courte : mode NAIVE, même bootId, index et fourchette déduits de l'id ("P3" -> 3, "F3"). */
    static PhilosopherEvent ev(String id, String type, long clock) {
        return ev(id, Integer.parseInt(id.substring(1)), type, clock, START + clock, "NAIVE", "boot1", "F" + id.substring(1));
    }

    /** Ce que le moniteur affiche pour ce philosophe. */
    MonitorState.PhilView view(String id) {
        return state.snapshot(START).philosophers().stream().filter(p -> p.id.equals(id)).findFirst().orElseThrow();
    }

    @Test
    @DisplayName("HUNGRY -> EATING -> DONE met a jour l'etat et le nombre de repas")
    void lifecycle() {
        state.onEvent(ev("P0", "HUNGRY", 1), START);
        assertEquals("HUNGRY", view("P0").state);
        state.onEvent(ev("P0", "EATING", 2), START);
        assertEquals("EATING", view("P0").state);
        state.onEvent(ev("P0", "DONE", 3), START);
        assertEquals("THINKING", view("P0").state);
        assertEquals(1, view("P0").meals);
        assertEquals(3, view("P0").lastClock);
    }

    @Test
    @DisplayName("Horloge logique : un trou est detecte (#2 puis #5 -> 2 evenements manquants)")
    void gapDetection() {
        state.onEvent(ev("P1", "HUNGRY", 1), START);
        state.onEvent(ev("P1", "EATING", 2), START);
        state.onEvent(ev("P1", "HUNGRY", 5), START);
        assertEquals(2, state.snapshot(START).gaps());
        assertEquals(2, view("P1").gaps);
    }

    @Test
    @DisplayName("Horloge logique : un doublon est ignore")
    void duplicateIgnored() {
        state.onEvent(ev("P1", "HUNGRY", 1), START);
        state.onEvent(ev("P1", "EATING", 2), START);
        state.onEvent(ev("P1", "EATING", 2), START);
        assertEquals(1, state.snapshot(START).duplicates());
        assertEquals(1, view("P1").meals, "le repas n'est pas compte deux fois");
    }

    @Test
    @DisplayName("Redemarrage d'un philosophe (nouveau bootId) : horloge remise a zero, pas de faux doublon")
    void restartDetection() {
        state.onEvent(ev("P2", 2, "HUNGRY", 1, START, "NAIVE", "A", ""), START);
        state.onEvent(ev("P2", 2, "EATING", 2, START, "NAIVE", "A", ""), START);
        state.onEvent(ev("P2", 2, "HUNGRY", 1, START, "NAIVE", "B", ""), START);
        assertEquals(0, state.snapshot(START).duplicates());
        assertEquals(1, view("P2").restarts);
    }

    @Test
    @DisplayName("Evenements emis avant le demarrage du moniteur = rattrapes")
    void catchUp() {
        state.onEvent(ev("P0", 0, "HUNGRY", 1, START - 5000, "INDEPENDENT", "b", ""), START + 10);
        state.onEvent(ev("P0", 0, "EATING", 2, START + 5, "INDEPENDENT", "b", ""), START + 10);
        assertEquals(1, state.snapshot(START).caughtUp());
        assertTrue(state.history(null, 10).get(1).caughtUp());
    }

    @Test
    @DisplayName("Historique ordonne par horloge logique meme si les evenements arrivent dans le desordre")
    void orderedHistory() {
        state.onEvent(ev("P3", "HUNGRY", 1), START);
        state.onEvent(ev("P3", "EATING", 2), START);
        state.onEvent(ev("P3", "DONE", 3), START);
        List<MonitorState.HistoryEntry> h = state.orderedHistory("P3");
        assertEquals(List.of(1L, 2L, 3L), h.stream().map(MonitorState.HistoryEntry::clock).toList());
    }

    @Test
    @DisplayName("Partie 2 : interblocage detecte quand chacun tient une fourchette et que plus rien ne bouge")
    void deadlockDetection() {
        for (int i = 0; i < 3; i++) {
            String id = "P" + i;
            state.onEvent(ev(id, i, "HUNGRY", 1, START, "NAIVE", "b", ""), START);
            state.onEvent(ev(id, i, "FORK_ACQUIRED", 2, START, "NAIVE", "b", "F" + i), START);
        }
        assertFalse(state.deadlockSuspected(START + 1000), "trop tot pour conclure");
        assertTrue(state.deadlockSuspected(START + MonitorState.DEADLOCK_QUIET_MS + 1));

        // P0 obtient sa 2e fourchette -> plus d'interblocage
        state.onEvent(ev("P0", 0, "FORK_ACQUIRED", 3, START, "NAIVE", "b", "F1"), START + 5000);
        assertFalse(state.deadlockSuspected(START + 20000));
    }

    @Test
    @DisplayName("Mode INDEPENDENT : jamais d'interblocage signale")
    void noDeadlockWhenIndependent() {
        state.onEvent(ev("P0", 0, "HUNGRY", 1, START, "INDEPENDENT", "b", ""), START);
        state.onEvent(ev("P1", 1, "HUNGRY", 1, START, "INDEPENDENT", "b", ""), START);
        assertFalse(state.deadlockSuspected(START + 60000));
    }

    @Test
    @DisplayName("Circuit breaker OPEN -> alerte")
    void circuitBreakerAlert() {
        state.onEvent(ev("P0", 0, "CB_STATE", 1, START, "NAIVE", "b", "OPEN"), START);
        assertEquals("OPEN", view("P0").circuitBreaker);
        assertFalse(state.snapshot(START).alerts().isEmpty());
    }
}
