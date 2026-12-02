package fr.master.philosophes.supervisor;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/internal/demo")
@ConditionalOnProperty(name = "demo.enabled", havingValue = "true")
class DemoLockController {
    @PostMapping("/locks")
    LockComparison compare() throws Exception {
        var executor = Executors.newFixedThreadPool(2);
        try {
            return new LockComparison(run(false, executor), run(true, executor));
        } finally {
            executor.shutdownNow();
        }
    }

    private PairResult run(boolean locked, java.util.concurrent.ExecutorService executor) throws Exception {
        // Les deux essais utilisent le vrai code d'attribution sur une table de test séparée.
        var table = new ForkTable(3, 300);
        var ready = new CountDownLatch(2);
        var start = new CountDownLatch(1);
        var first = executor.submit(() -> request(table, locked, "P0", 0, ready, start));
        var second = executor.submit(() -> request(table, locked, "P1", 1, ready, start));
        if (!ready.await(2, TimeUnit.SECONDS)) throw new IllegalStateException("Threads non disponibles");
        start.countDown();
        return new PairResult(first.get(3, TimeUnit.SECONDS), second.get(3, TimeUnit.SECONDS));
    }

    private boolean request(ForkTable table, boolean locked, String id, int left,
                            CountDownLatch ready, CountDownLatch start) throws InterruptedException {
        ready.countDown();
        start.await();
        return locked ? table.takePairLocked(id, left, left + 1) : table.takePairNaive(id, left, left + 1);
    }

    record LockComparison(PairResult withoutLock, PairResult withLock) {}
    record PairResult(boolean p0, boolean p1) {}
}
