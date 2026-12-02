package fr.master.philosophes.supervisor;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests de concurrence (parties 3.1 et 3.2) : de vrais threads envoient des demandes au même instant.
 *
 * Pour les faire partir ensemble, on utilise un CountDownLatch(1) : chaque thread attend
 * (start.await()) puis le test « ouvre la porte » d'un coup (start.countDown()).
 * On compare la version SANS verrou (qui doit montrer le bug) et la version AVEC verrou (qui doit être correcte).
 */
class ForkTableConcurrencyTest {

    /**
     * Lance deux demandes exactement en même temps et renvoie [résultat de a, résultat de b].
     * Callable = une tâche qui renvoie une valeur ; Future = le résultat qu'on récupère plus tard avec get().
     */
    private static boolean[] simultaneous(Callable<Boolean> a, Callable<Boolean> b) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            CountDownLatch start = new CountDownLatch(1);
            Future<Boolean> fa = pool.submit(() -> { start.await(); return a.call(); });
            Future<Boolean> fb = pool.submit(() -> { start.await(); return b.call(); });
            start.countDown();
            return new boolean[]{fa.get(5, TimeUnit.SECONDS), fb.get(5, TimeUnit.SECONDS)};
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    @DisplayName("3.1 SANS verrou : une meme fourchette peut etre attribuee a deux philosophes")
    void naiveSingleForkDoubleGrant() throws Exception {
        // Pause de 50 ms entre « vérifier » et « prendre » : les deux threads voient F1 libre
        ForkTable table = new ForkTable(5, 50);
        boolean[] r = simultaneous(() -> table.takeNaive(1, "P0"), () -> table.takeNaive(1, "P1"));
        assertTrue(r[0] && r[1],
                "Faille attendue : les deux philosophes recoivent 'granted=true' pour F1");
    }

    @Test
    @DisplayName("3.1 SANS verrou : deux paires qui se chevauchent sont accordees en meme temps")
    void naivePairDoubleGrant() throws Exception {
        // On répète 20 fois et on compte combien de fois les deux paires sont accordées (ce qui est un bug)
        int violations = 0;
        for (int trial = 0; trial < 20; trial++) {
            ForkTable table = new ForkTable(5, 30);
            // P0 veut F0+F1, P1 veut F1+F2 : F1 est partagee
            boolean[] r = simultaneous(() -> table.takePairNaive("P0", 0, 1),
                                       () -> table.takePairNaive("P1", 1, 2));
            if (r[0] && r[1]) violations++;
        }
        assertTrue(violations > 0, "La version sans verrou doit montrer au moins une double attribution");
        System.out.println("[3.1] doubles attributions sans verrou : " + violations + " / 20 essais");
    }

    @Test
    @DisplayName("3.2 AVEC verrou : jamais deux philosophes sur la meme fourchette")
    void lockedPairNeverDoubleGrant() throws Exception {
        // Même scénario 200 fois, avec le verrou : ça ne doit JAMAIS arriver
        for (int trial = 0; trial < 200; trial++) {
            ForkTable table = new ForkTable(5, 2);
            boolean[] r = simultaneous(() -> table.takePairLocked("P0", 0, 1),
                                       () -> table.takePairLocked("P1", 1, 2));
            assertFalse(r[0] && r[1], "Essai " + trial + " : double attribution avec verrou !");
            assertTrue(r[0] || r[1], "Exactement un des deux doit obtenir ses fourchettes");
        }
    }

    @Test
    @DisplayName("3.2 Charge : 5 philosophes x 200 repas, au plus 1 utilisateur par fourchette")
    void lockedStressInvariant() throws Exception {
        int n = 5, meals = 200;
        ForkTable table = new ForkTable(n, 0);
        // users[i] = nombre de philosophes en train d'utiliser la fourchette i (doit toujours rester <= 1)
        AtomicInteger[] users = new AtomicInteger[n];
        for (int i = 0; i < n; i++) users[i] = new AtomicInteger();
        AtomicInteger maxSeen = new AtomicInteger();
        AtomicInteger totalMeals = new AtomicInteger();

        ExecutorService pool = Executors.newFixedThreadPool(n);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<?>> futures = new ArrayList<>();
        for (int p = 0; p < n; p++) {
            final int idx = p;
            final String id = "P" + p;
            final int left = idx, right = (idx + 1) % n;
            futures.add(pool.submit(() -> {
                start.await();
                for (int m = 0; m < meals; m++) {
                    while (!table.takePairLocked(id, left, right)) {
                        Thread.onSpinWait(); // refusé : on réessaie tout de suite
                    }
                    // "manger" : on compte les utilisateurs simultanes de chaque fourchette
                    int a = users[left].incrementAndGet();
                    int b = users[right].incrementAndGet();
                    maxSeen.accumulateAndGet(Math.max(a, b), Math::max);
                    Thread.yield();
                    users[left].decrementAndGet();
                    users[right].decrementAndGet();
                    table.release(left, id);
                    table.release(right, id);
                    totalMeals.incrementAndGet();
                }
                return null;
            }));
        }
        start.countDown();
        for (Future<?> f : futures) f.get(30, TimeUnit.SECONDS);
        pool.shutdown();

        assertEquals(1, maxSeen.get(), "Une fourchette a ete utilisee par 2 philosophes en meme temps");
        assertEquals(n * meals, totalMeals.get(), "Tous les repas doivent avoir lieu (pas d'interblocage)");
    }
}
