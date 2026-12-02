package fr.master.philosophes.supervisor;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;

/**
 * État des fourchettes, géré par le superviseur.
 *
 * C'est une classe Java simple, sans annotation Spring : on peut donc la tester
 * seule, avec de vrais threads (voir ForkTableConcurrencyTest).
 *
 * Représentation : un tableau de chaînes, une case par fourchette.
 *   holders[i] == null  -> la fourchette i est libre
 *   holders[i] == "P2"  -> la fourchette i est tenue par le philosophe P2
 *
 * Deux familles d'opérations :
 *  - NAÏVES (parties 2 et 3.1) : « vérifier puis prendre » sans aucune protection.
 *    Deux threads peuvent voir la même fourchette libre au même moment et la prendre tous les deux.
 *  - AVEC VERROU (partie 3.2) : la vérification des deux fourchettes et leur réservation
 *    se font dans une seule section critique, protégée par un ReentrantLock.
 */
public class ForkTable {

    /** holders[i] = identifiant du philosophe qui tient la fourchette i, ou null si elle est libre. */
    private final String[] holders;

    /**
     * Verrou de la partie 3.2.
     * « true » = verrou équitable : les threads en attente passent dans l'ordre d'arrivée (FIFO).
     */
    private final ReentrantLock lock = new ReentrantLock(true);

    /**
     * Pause (en ms) insérée entre « vérifier » et « prendre ».
     * Elle ne change pas la logique : elle agrandit seulement le moment où deux threads
     * peuvent se croiser, pour que le bug de la version naïve soit visible à chaque fois.
     * volatile : la valeur peut être changée à chaud par /admin/chaos depuis un autre thread.
     */
    private volatile long raceWindowMs;

    /** Compteurs affichés par /admin/stats (AtomicLong car plusieurs threads les modifient). */
    private final AtomicLong grantCount = new AtomicLong();
    private final AtomicLong refusalCount = new AtomicLong();

    public ForkTable(int forkCount, long raceWindowMs) {
        this.holders = new String[forkCount]; // toutes les cases valent null : tout est libre
        this.raceWindowMs = raceWindowMs;
    }

    // ------------------------------------------------------------------ lecture

    /** Vrai si personne ne tient la fourchette. */
    public boolean isAvailable(int fork) {
        check(fork);
        return holders[fork] == null;
    }

    /** Le philosophe qui tient la fourchette, ou null. */
    public String holderOf(int fork) {
        check(fork);
        return holders[fork];
    }

    // ------------------------------------------------------------------ partie 2 : une fourchette, sans verrou

    /**
     * Donne la fourchette au philosophe si elle est libre.
     *
     * Volontairement naïf :
     *  - aucun contrôle global (on ne regarde pas les autres fourchettes du philosophe) ;
     *  - aucune protection contre deux appels simultanés (« check-then-act »).
     */
    public boolean takeNaive(int fork, String philosopher) {
        check(fork);
        if (philosopher.equals(holders[fork])) {
            // Il l'a déjà : c'est une demande rejouée par le Retry après un timeout. On répond oui.
            return true;
        }
        if (holders[fork] == null) {          // 1. vérifier
            pause();                          //    (fenêtre de course)
            holders[fork] = philosopher;      // 2. prendre -> deux threads peuvent arriver ici en même temps
            grantCount.incrementAndGet();
            return true;
        }
        refusalCount.incrementAndGet();
        return false;
    }

    // ------------------------------------------------------------------ partie 3.1 : deux fourchettes, sans verrou

    /** Comme takePairLocked, mais sans verrou : sert à montrer la double attribution. */
    public boolean takePairNaive(String philosopher, int left, int right) {
        check(left);
        check(right);
        if (holders[left] == null && holders[right] == null) {   // vérifier les deux
            pause();
            holders[left] = philosopher;                          // réserver les deux
            holders[right] = philosopher;
            grantCount.incrementAndGet();
            return true;
        }
        refusalCount.incrementAndGet();
        return false;
    }

    // ------------------------------------------------------------------ partie 3.2 : deux fourchettes, avec verrou

    /**
     * Section critique : « F_i et F_i+1 sont libres ? -> réserver les deux, sinon refuser ».
     * Un seul thread à la fois peut l'exécuter.
     *
     * C'est du tout ou rien : un philosophe n'a jamais une seule fourchette,
     * donc l'interblocage « chacun tient une fourchette et attend l'autre » est impossible.
     */
    public boolean takePairLocked(String philosopher, int left, int right) {
        check(left);
        check(right);
        lock.lock();
        try {
            if (freeOrMine(left, philosopher) && freeOrMine(right, philosopher)) {
                // Même pause que dans la version naïve : si ça reste correct, c'est grâce au verrou.
                pause();
                holders[left] = philosopher;
                holders[right] = philosopher;
                grantCount.incrementAndGet();
                return true;
            }
            refusalCount.incrementAndGet();
            return false;
        } finally {
            lock.unlock(); // toujours rendre le verrou, même si une exception est levée
        }
    }

    // ------------------------------------------------------------------ libération

    /**
     * Libère la fourchette, seulement si c'est bien ce philosophe qui la tient.
     * Appeler deux fois de suite ne pose pas de problème (idempotent) :
     * c'est important car le Retry du philosophe peut rejouer un « release ».
     */
    public boolean release(int fork, String philosopher) {
        check(fork);
        lock.lock();
        try {
            if (philosopher.equals(holders[fork])) {
                holders[fork] = null;
                return true;
            }
            return false;
        } finally {
            lock.unlock();
        }
    }

    /** Libère tout et remet les compteurs à zéro (pour sortir d'un interblocage pendant la démo). */
    public void reset() {
        lock.lock();
        try {
            for (int i = 0; i < holders.length; i++) {
                holders[i] = null;
            }
            grantCount.set(0);
            refusalCount.set(0);
        } finally {
            lock.unlock();
        }
    }

    // ------------------------------------------------------------------ divers

    /** Liste de l'état de chaque fourchette, renvoyée en JSON par GET /forks. */
    public List<ForkState> snapshot() {
        List<ForkState> list = new ArrayList<>();
        for (int i = 0; i < holders.length; i++) {
            list.add(new ForkState(i, holders[i] == null, holders[i]));
        }
        return list;
    }

    public long grantCount() {
        return grantCount.get();
    }

    public long refusalCount() {
        return refusalCount.get();
    }

    public long getRaceWindowMs() {
        return raceWindowMs;
    }

    public void setRaceWindowMs(long raceWindowMs) {
        this.raceWindowMs = Math.max(0, raceWindowMs);
    }

    /** Libre, ou déjà à moi (cas d'une requête rejouée par le Retry). */
    private boolean freeOrMine(int fork, String philosopher) {
        return holders[fork] == null || holders[fork].equals(philosopher);
    }

    /** Attend raceWindowMs millisecondes (ne fait rien si la valeur est 0). */
    private void pause() {
        if (raceWindowMs <= 0) {
            return;
        }
        try {
            Thread.sleep(raceWindowMs);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt(); // on remet le drapeau d'interruption pour l'appelant
        }
    }

    /** Refuse un numéro de fourchette inexistant (le contrôleur le transforme en HTTP 400). */
    private void check(int fork) {
        if (fork < 0 || fork >= holders.length) {
            throw new IllegalArgumentException("Fourchette inconnue : " + fork);
        }
    }

    /** État d'une fourchette, tel qu'il est renvoyé en JSON. */
    public record ForkState(int id, boolean available, String holder) {
    }
}
