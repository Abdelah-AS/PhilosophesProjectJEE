package fr.master.philosophes.philosopher;

import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;

/**
 * La vie du philosophe :  Penser -> Avoir faim -> Manger -> Penser ...
 *
 * Événements publiés à chaque tour :  HUNGRY  ->  EATING  ->  DONE
 * (plus FORK_ACQUIRED / FORK_RELEASED quand il y a un superviseur, pour que le moniteur voie les fourchettes).
 *
 * La boucle tourne dans son propre thread, pour ne pas bloquer le serveur web (/status reste disponible).
 */
@Component
public class PhilosopherEngine {

    private static final Logger log = LoggerFactory.getLogger(PhilosopherEngine.class);

    public enum State { THINKING, HUNGRY, EATING }

    private final PhilosopherProperties props;
    private final SupervisorClient supervisor;
    private final EventPublisher events;

    // volatile : écrits par le thread du philosophe, lus par le thread HTTP de /status
    private volatile boolean running;
    private volatile State state = State.THINKING;
    private volatile String waitingFor = "";

    /** Fourchettes tenues en ce moment (ensemble trié et utilisable par plusieurs threads). */
    private final Set<Integer> held = new ConcurrentSkipListSet<>();
    private final AtomicLong meals = new AtomicLong();
    private Thread thread;
    private boolean demoNaive;

    public PhilosopherEngine(PhilosopherProperties props, SupervisorClient supervisor, EventPublisher events) {
        this.props = props;
        this.supervisor = supervisor;
        this.events = events;
    }

    /** Appelé par Spring quand l'application est complètement démarrée. */
    @EventListener(ApplicationReadyEvent.class)
    public void onReady() {
        if (props.isAutostart()) {
            start();
        }
    }

    /** Lance le thread du philosophe (une seule fois). */
    public synchronized void start() {
        if (running) return;
        if (thread != null && thread.isAlive()) {
            throw new IllegalStateException("La boucle precedente est encore active");
        }
        running = true;
        thread = new Thread(this::loop, "philosopher-" + props.id());
        thread.start();
        log.info("{} demarre en mode {} (fourchettes F{} et F{})",
                props.id(), props.getMode(), props.leftFork(), props.rightFork());
    }

    /** Appelé par Spring à l'arrêt de l'application : on demande au thread de s'arrêter. */
    @PreDestroy
    public synchronized void stop() {
        running = false;
        if (thread != null) thread.interrupt(); // réveille le thread s'il est dans un sleep()
    }

    synchronized void pauseForDemo() throws InterruptedException {
        stop();
        if (thread != null) {
            thread.join(20000);
            if (thread.isAlive()) throw new IllegalStateException("Arrêt du philosophe trop long");
        }
    }

    synchronized void startDemo(Mode mode) {
        if (running || (thread != null && thread.isAlive())) {
            throw new IllegalStateException("Arrêtez le philosophe avant de changer de mode");
        }
        props.setMode(mode);
        demoNaive = mode == Mode.NAIVE;
        events.publish("MODE_CHANGED", mode.name());
        start();
    }

    /** Répète les tours tant que le philosophe n'est pas arrêté. */
    private void loop() {
        try {
            runCycles();
        } finally {
            Thread.interrupted();
            releaseForks();
            waitingFor = "";
            state = State.THINKING;
        }
    }

    private void runCycles() {
        while (running) {
            try {
                cycle();
            } catch (InterruptedException e) {
                break; // stop() a été appelé
            } catch (Exception e) {
                // Une erreur imprévue ne doit pas tuer le philosophe : on attend un peu et on recommence.
                log.error("Erreur inattendue dans la boucle, on continue", e);
                try {
                    Thread.sleep(1000);
                } catch (InterruptedException ie) {
                    break;
                }
            }
        }
    }

    /** Un tour complet. Public pour pouvoir le tester sans démarrer de thread. */
    public void cycle() throws InterruptedException {
        reconcileForksInDoubt();

        // 1. Penser
        state = State.THINKING;
        Thread.sleep(random(props.getThinkMinMs(), props.getThinkMaxMs()));

        // 2. Avoir faim
        state = State.HUNGRY;
        events.publish("HUNGRY", "veut F" + props.leftFork() + "+F" + props.rightFork());

        if (!acquireForks()) {
            return; // arrêt demandé pendant l'attente : on ne mange pas
        }

        // 3. Manger
        state = State.EATING;
        long n = meals.incrementAndGet();
        events.publish("EATING", "repas #" + n + " fourchettes=" + new TreeSet<>(held));
        Thread.sleep(random(props.getEatMinMs(), props.getEatMaxMs()));

        // 4. Rendre les fourchettes et recommencer à penser
        releaseForks();
        state = State.THINKING;
        events.publish("DONE", "repas #" + n + " termine");
    }

    // ------------------------------------------------------------------ prendre les fourchettes

    /** Renvoie true quand le philosophe peut manger, false si on l'a arrêté pendant l'attente. */
    private boolean acquireForks() throws InterruptedException {
        switch (props.getMode()) {
            case INDEPENDENT -> {
                return true; // partie 1 : chacun a ses fourchettes, rien à demander
            }
            case NAIVE -> {
                // Partie 2 : gauche puis droite, en GARDANT la gauche pendant qu'on attend la droite.
                // Si tous les philosophes ont leur gauche en même temps -> interblocage.
                if (!acquireOne(props.leftFork())) return false;
                Thread.sleep(demoNaive ? Math.max(7000, props.getPauseBetweenForksMs()) : props.getPauseBetweenForksMs());
                return acquireOne(props.rightFork());
            }
            default -> {
                return acquirePair(); // LOCKED, partie 3.2
            }
        }
    }

    /** Partie 2 : demander au superviseur si la fourchette est libre, puis la prendre. Recommencer si refus. */
    private boolean acquireOne(int fork) throws InterruptedException {
        waitingFor = "F" + fork;
        while (running) {
            // .join() attend la réponse (ou le fallback si le superviseur ne répond pas)
            if (supervisor.canTake(fork, props.id()).join()
                    && supervisor.takeFork(fork, props.id()).join()) {
                held.add(fork);
                waitingFor = "";
                events.publish("FORK_ACQUIRED", "F" + fork);
                return true;
            }
            Thread.sleep(props.getRetryWaitMs());
        }
        return false;
    }

    /** Partie 3.2 : une seule demande pour les deux fourchettes. Recommencer si refus. */
    private boolean acquirePair() throws InterruptedException {
        int l = props.leftFork();
        int r = props.rightFork();
        waitingFor = "F" + l + "+F" + r;
        while (running) {
            if (supervisor.takePair(props.id(), l, r).join()) {
                held.add(l);
                held.add(r);
                waitingFor = "";
                events.publish("FORK_ACQUIRED", "F" + l);
                events.publish("FORK_ACQUIRED", "F" + r);
                return true;
            }
            Thread.sleep(props.getRetryWaitMs());
        }
        return false;
    }

    // ------------------------------------------------------------------ rendre les fourchettes

    private void releaseForks() {
        if (held.isEmpty()) return; // mode INDEPENDENT : rien à rendre

        if (props.getMode() == Mode.LOCKED) {
            supervisor.releasePair(props.id(), props.leftFork(), props.rightFork()).join();
        } else {
            for (int f : held) {
                supervisor.releaseFork(f, props.id()).join();
            }
        }
        // Même si le superviseur n'a pas répondu, on considère les fourchettes rendues de notre côté.
        // Le SupervisorClient les a alors notées « dans le doute » : reconcileForksInDoubt() les rendra plus tard.
        for (int f : held) {
            events.publish("FORK_RELEASED", "F" + f);
        }
        held.clear();
    }

    /**
     * Au début de chaque tour (le philosophe ne tient rien), on rend les fourchettes « dans le doute ».
     *
     * Exemple : le superviseur est lent, notre demande « take F2 » part en timeout
     * mais le superviseur finit quand même par nous donner F2. Pour nous, on n'a rien ;
     * pour lui, F2 est à nous. Sans cette étape, F2 resterait bloquée pour toujours.
     */
    private void reconcileForksInDoubt() {
        for (int f : supervisor.forksInDoubt()) {
            if (held.contains(f)) continue; // celle-ci, on la tient vraiment : on la garde
            boolean ok = supervisor.releaseFork(f, props.id()).join();
            log.info("Reconciliation F{} : {}", f, ok ? "liberee" : "superviseur toujours injoignable");
        }
    }

    // ------------------------------------------------------------------ utilitaires

    /** Nombre aléatoire entre min et max inclus. */
    private static long random(long min, long max) {
        if (max <= min) return min;
        return ThreadLocalRandom.current().nextLong(min, max + 1);
    }

    /** Utilisé par les tests pour exécuter cycle() sans démarrer le thread. */
    void setRunningForTest(boolean value) {
        this.running = value;
    }

    // Accesseurs lus par StatusController
    public State state() { return state; }
    public Set<Integer> held() { return Set.copyOf(held); }
    public long meals() { return meals.get(); }
    public String waitingFor() { return waitingFor; }
}
