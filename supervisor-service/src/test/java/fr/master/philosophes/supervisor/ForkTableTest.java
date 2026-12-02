package fr.master.philosophes.supervisor;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests unitaires du superviseur, avec un seul thread.
 * On vérifie les règles de base de ForkTable : prendre, refuser, rendre, tout ou rien.
 * (JUnit 5 : chaque méthode @Test est un test indépendant, assertX fait échouer le test si c'est faux.)
 */
class ForkTableTest {

    private ForkTable table;

    /** Exécuté avant CHAQUE test : chaque test part d'une table neuve de 5 fourchettes libres. */
    @BeforeEach
    void setUp() {
        table = new ForkTable(5, 0);
    }

    @Test
    @DisplayName("Au depart toutes les fourchettes sont libres")
    void allForksFreeAtStart() {
        for (int i = 0; i < 5; i++) {
            assertTrue(table.isAvailable(i));
            assertNull(table.holderOf(i));
        }
    }

    @Test
    @DisplayName("Une fourchette prise est refusee au philosophe suivant")
    void takenForkIsRefused() {
        assertTrue(table.takeNaive(1, "P0"));
        assertFalse(table.takeNaive(1, "P1"));
        assertEquals("P0", table.holderOf(1));
    }

    @Test
    @DisplayName("Seul le detenteur peut liberer, et la liberation est idempotente")
    void onlyHolderCanRelease() {
        table.takeNaive(2, "P1");
        assertFalse(table.release(2, "P3"), "un autre philosophe ne peut pas liberer");
        assertTrue(table.release(2, "P1"));
        assertFalse(table.release(2, "P1"), "2e liberation : sans effet, sans erreur");
        assertTrue(table.isAvailable(2));
    }

    @Test
    @DisplayName("Superviseur naif : aucun controle global (un philosophe peut tout accaparer)")
    void naiveSupervisorHasNoGlobalControl() {
        // Faille de la partie 2 : rien n'empeche P0 de prendre des fourchettes qui ne sont pas les siennes
        assertTrue(table.takeNaive(0, "P0"));
        assertTrue(table.takeNaive(3, "P0"));
        assertTrue(table.takeNaive(4, "P0"));
        assertEquals("P0", table.holderOf(3));
    }

    @Test
    @DisplayName("Paire avec verrou : tout ou rien")
    void lockedPairIsAllOrNothing() {
        table.takeNaive(1, "P4");
        assertFalse(table.takePairLocked("P0", 0, 1), "F1 occupee -> refus");
        assertTrue(table.isAvailable(0), "F0 ne doit PAS rester reservee apres un refus");
        table.release(1, "P4");
        assertTrue(table.takePairLocked("P0", 0, 1));
        assertEquals("P0", table.holderOf(0));
        assertEquals("P0", table.holderOf(1));
    }

    @Test
    @DisplayName("Idempotence : redemander une fourchette qu'on tient deja repond oui (utile pour le Retry)")
    void takeIsIdempotent() {
        assertTrue(table.takeNaive(0, "P0"));
        assertTrue(table.takeNaive(0, "P0"));
        assertTrue(table.takePairLocked("P1", 1, 2));
        assertTrue(table.takePairLocked("P1", 1, 2));
        assertFalse(table.takePairLocked("P2", 2, 3));
    }

    @Test
    @DisplayName("Identifiant de fourchette invalide -> exception")
    void invalidFork() {
        assertThrows(IllegalArgumentException.class, () -> table.isAvailable(5));
        assertThrows(IllegalArgumentException.class, () -> table.takeNaive(-1, "P0"));
    }

    @Test
    @DisplayName("reset libere tout")
    void resetFreesEverything() {
        table.takePairLocked("P0", 0, 1);
        table.reset();
        table.snapshot().forEach(f -> assertTrue(f.available()));
    }
}
