package fr.master.philosophes.supervisor;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Partie 2 : on montre l'INTERBLOCAGE avec le superviseur naïf.
 * Chaque philosophe prend sa fourchette gauche, puis attend la droite... qui est la gauche de son voisin.
 * Puis, partie 3.2 : le même scénario avec la réservation des deux fourchettes d'un coup ne bloque plus.
 *
 * Les 5 philosophes sont simulés par 5 threads qui appellent directement ForkTable (sans HTTP).
 */
class DeadlockScenarioTest {

    @Test
    @DisplayName("Partie 2 : chacun tient sa fourchette gauche et attend la droite -> interblocage")
    void naiveSupervisorLeadsToDeadlock() throws Exception {
        int n = 5;
        ForkTable table = new ForkTable(n, 0);
        // CyclicBarrier(n) : chaque thread s'arrête à await() jusqu'à ce que les n threads y soient arrivés.
        // Ici ça force le pire cas : tout le monde a sa fourchette gauche avant de demander la droite.
        CyclicBarrier everyoneHasLeft = new CyclicBarrier(n);
        AtomicInteger ate = new AtomicInteger();
        ExecutorService pool = Executors.newFixedThreadPool(n);

        for (int p = 0; p < n; p++) {
            final String id = "P" + p;
            final int left = p, right = (p + 1) % n;
            pool.submit(() -> {
                // 1. demander la gauche (interroger puis demander, comme dans le sujet)
                while (!(table.isAvailable(left) && table.takeNaive(left, id))) {
                    Thread.sleep(5);
                }
                everyoneHasLeft.await(); // tout le monde a sa gauche : pire cas, mais tout a fait possible
                // 2. demander la droite pendant 1 seconde, sans lacher la gauche
                long end = System.currentTimeMillis() + 1000;
                while (System.currentTimeMillis() < end) {
                    if (table.isAvailable(right) && table.takeNaive(right, id)) {
                        ate.incrementAndGet();
                        return null;
                    }
                    Thread.sleep(20);
                }
                return null;
            });
        }
        pool.shutdown(); // plus de nouvelles tâches ; on attend la fin de celles en cours
        assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));

        assertEquals(0, ate.get(), "Personne ne peut manger : c'est l'interblocage");
        for (int i = 0; i < n; i++) {
            assertEquals("P" + i, table.holderOf(i), "P" + i + " tient toujours sa fourchette gauche F" + i);
        }
    }

    @Test
    @DisplayName("Partie 3.2 : meme scenario avec la reservation atomique -> tout le monde mange")
    void lockedSupervisorAvoidsDeadlock() throws Exception {
        int n = 5, meals = 20;
        ForkTable table = new ForkTable(n, 0);
        AtomicInteger ate = new AtomicInteger();
        ExecutorService pool = Executors.newFixedThreadPool(n);
        CountDownLatch start = new CountDownLatch(1);

        for (int p = 0; p < n; p++) {
            final String id = "P" + p;
            final int left = p, right = (p + 1) % n;
            pool.submit(() -> {
                start.await();
                for (int m = 0; m < meals; m++) {
                    while (!table.takePairLocked(id, left, right)) {
                        Thread.sleep(1);
                    }
                    ate.incrementAndGet();
                    table.release(left, id);
                    table.release(right, id);
                }
                return null;
            });
        }
        start.countDown();
        pool.shutdown();
        assertTrue(pool.awaitTermination(20, TimeUnit.SECONDS), "Les philosophes doivent tous terminer");
        assertEquals(n * meals, ate.get());
    }
}
