package fr.master.philosophes.monitor;

import java.util.*;

/**
 * État reconstruit par le moniteur à partir des événements reçus de Kafka.
 * Classe Java simple, testable sans Kafka ni Spring (voir MonitorStateTest).
 *
 * Grâce à l'horloge logique de chaque philosophe (1, 2, 3, ...), le moniteur peut :
 *  - remettre l'historique de chaque philosophe dans l'ordre ;
 *  - repérer un TROU (on reçoit #7 après #5 : le #6 a été perdu) ;
 *  - repérer un DOUBLON (on reçoit #5 une deuxième fois) ;
 *  - repérer un REDÉMARRAGE du philosophe (bootId différent, horloge repartie de 1).
 *
 * Il signale aussi un INTERBLOCAGE probable (partie 2) : tous les philosophes ont faim,
 * chacun tient exactement une fourchette, et plus rien ne bouge depuis 4 secondes.
 *
 * Toutes les méthodes publiques sont « synchronized » : le thread Kafka écrit pendant que
 * les threads HTTP lisent, un seul à la fois peut donc toucher aux données.
 */
public class MonitorState {

    /** Durée sans aucun événement au bout de laquelle on soupçonne un interblocage. */
    public static final long DEADLOCK_QUIET_MS = 4000;
    /** On ne garde que les 3000 derniers événements en mémoire. */
    private static final int MAX_HISTORY = 3000;
    private static final int MAX_ALERTS = 20;

    private final long startedAt;
    /** Un PhilView par philosophe, rangés par identifiant (TreeMap = trié). */
    private final Map<String, PhilView> philosophers = new TreeMap<>();
    /** File : on ajoute à la fin, on retire au début quand c'est plein. */
    private final Deque<HistoryEntry> history = new ArrayDeque<>();
    private final Deque<String> alerts = new ArrayDeque<>();

    // Compteurs globaux affichés en haut de la page
    private long received;
    private long caughtUp;
    private long gaps;
    private long duplicates;
    private long lastActivityAt;
    private long pauseStartedAt;
    private long pauseEndedAt;
    private long pauseCaughtUp;

    synchronized void beginPause(long now) {
        pauseStartedAt = now;
        pauseEndedAt = 0;
        pauseCaughtUp = 0;
    }

    synchronized void endPause(long now) {
        pauseEndedAt = now;
    }

    synchronized long pauseCaughtUp() {
        return pauseCaughtUp;
    }

    public MonitorState(long startedAt) {
        this.startedAt = startedAt;
    }

    // ------------------------------------------------------------------ réception d'un événement

    public synchronized void onEvent(PhilosopherEvent e, long receivedAt) {
        received++;
        // Émis avant le démarrage du moniteur = émis pendant qu'il était arrêté
        boolean duringPause = pauseStartedAt != 0 && e.timestamp() >= pauseStartedAt
                && (pauseEndedAt == 0 || e.timestamp() < pauseEndedAt);
        if (duringPause) pauseCaughtUp++;
        boolean isCatchUp = e.timestamp() < startedAt || duringPause;
        if (isCatchUp) caughtUp++;

        // Premier événement de ce philosophe : on crée sa fiche
        PhilView p = philosophers.computeIfAbsent(e.philosopherId(), id -> new PhilView(id, e.index()));
        p.mode = e.mode();
        String anomaly = "";

        // --- 1. Le philosophe a-t-il redémarré ? ---
        if (p.bootId != null && !p.bootId.equals(e.bootId())) {
            p.restarts++;
            p.lastClock = 0;          // son horloge repart de 1 : on oublie l'ancienne valeur
            p.heldForks.clear();
            anomaly = "redemarrage du philosophe";
            alert(e.philosopherId() + " a redemarre (horloge remise a 0)");
        }
        p.bootId = e.bootId();

        // --- 2. Vérifier l'horloge logique (on attend lastClock + 1) ---
        if (p.lastClock != 0 && e.clock() <= p.lastClock) {
            // Déjà vu : doublon. On l'affiche dans l'historique mais on ne l'applique pas une 2e fois.
            duplicates++;
            addHistory(e, receivedAt, isCatchUp, "doublon (deja vu #" + p.lastClock + ")");
            return;
        }
        if (p.lastClock != 0 && e.clock() > p.lastClock + 1) {
            // Il manque des numéros entre lastClock et clock : des événements ont été perdus.
            long missing = e.clock() - p.lastClock - 1;
            gaps += missing;
            p.gaps += missing;
            anomaly = missing + " evenement(s) manquant(s)";
            alert(e.philosopherId() + " : trou dans l'historique, " + missing + " evenement(s) jamais recu(s)");
        }
        p.lastClock = e.clock();
        lastActivityAt = receivedAt;

        // --- 3. Mettre à jour l'état du philosophe selon le type d'événement ---
        switch (e.type()) {
            case "MODE_CHANGED" -> {
                p.state = "THINKING";
                p.heldForks.clear();
            }
            case "HUNGRY" -> p.state = "HUNGRY";
            case "EATING" -> { p.state = "EATING"; p.meals++; }
            case "DONE" -> p.state = "THINKING";
            case "FORK_ACQUIRED" -> p.heldForks.add(forkNumber(e.detail()));
            case "FORK_RELEASED" -> p.heldForks.remove(forkNumber(e.detail()));
            case "FALLBACK" -> p.fallbacks++;
            case "CB_STATE" -> {
                p.circuitBreaker = e.detail();
                if ("OPEN".equals(e.detail())) alert(e.philosopherId() + " : circuit breaker OUVERT");
            }
            default -> { } // type inconnu : on l'affiche seulement dans l'historique
        }
        addHistory(e, receivedAt, isCatchUp, anomaly);
    }

    // ------------------------------------------------------------------ lecture

    /** Tout ce que la page affiche, en un seul objet. */
    public synchronized Snapshot snapshot(long now) {
        // On renvoie des COPIES : le JSON est écrit après la sortie du synchronized,
        // pendant que le thread Kafka continue de modifier les originaux.
        List<PhilView> list = new ArrayList<>();
        for (PhilView p : philosophers.values()) list.add(p.copy());
        list.sort(Comparator.comparingInt(v -> v.index)); // P0, P1, ... (et pas P0, P1, P10, P2)
        return new Snapshot(startedAt, received, caughtUp, gaps, duplicates,
                deadlockSuspected(now), list, new ArrayList<>(alerts));
    }

    /** Les « limit » derniers événements, le plus récent en premier (philosopherId null ou vide = tous). */
    public synchronized List<HistoryEntry> history(String philosopherId, int limit) {
        boolean all = philosopherId == null || philosopherId.isBlank();
        List<HistoryEntry> out = new ArrayList<>();
        Iterator<HistoryEntry> it = history.descendingIterator(); // parcours de la fin vers le début
        while (it.hasNext() && out.size() < limit) {
            HistoryEntry h = it.next();
            if (all || philosopherId.equals(h.philosopherId())) {
                out.add(h);
            }
        }
        return out;
    }

    /** Historique d'un philosophe trié par horloge logique (et non par heure de réception). */
    public synchronized List<HistoryEntry> orderedHistory(String philosopherId) {
        List<HistoryEntry> out = new ArrayList<>();
        for (HistoryEntry h : history) {
            if (h.philosopherId().equals(philosopherId)) out.add(h);
        }
        out.sort(Comparator.comparingLong(HistoryEntry::clock));
        return out;
    }

    /**
     * Interblocage probable si : au moins 2 philosophes, tous en mode supervisé,
     * tous HUNGRY avec exactement une fourchette, et aucun événement depuis DEADLOCK_QUIET_MS.
     */
    public synchronized boolean deadlockSuspected(long now) {
        if (philosophers.size() < 2) return false;
        for (PhilView p : philosophers.values()) {
            if ("INDEPENDENT".equals(p.mode)) return false;
            if (!"HUNGRY".equals(p.state) || p.heldForks.size() != 1) return false;
        }
        return now - lastActivityAt >= DEADLOCK_QUIET_MS;
    }

    /** Bouton « Vider l'affichage ». */
    public synchronized void reset() {
        philosophers.clear();
        history.clear();
        alerts.clear();
        received = caughtUp = gaps = duplicates = 0;
    }

    // ------------------------------------------------------------------ méthodes internes

    private void addHistory(PhilosopherEvent e, long receivedAt, boolean isCatchUp, String anomaly) {
        history.addLast(new HistoryEntry(e.philosopherId(), e.clock(), e.type(), e.detail(),
                e.timestamp(), receivedAt, isCatchUp, anomaly));
        if (history.size() > MAX_HISTORY) history.removeFirst(); // on oublie le plus ancien
    }

    /** Ajoute une alerte en tête de liste (les plus récentes d'abord). */
    private void alert(String msg) {
        alerts.addFirst(msg);
        if (alerts.size() > MAX_ALERTS) alerts.removeLast();
    }

    /** "F3" -> 3. Le philosophe envoie toujours le detail sous cette forme pour FORK_ACQUIRED / FORK_RELEASED. */
    private static int forkNumber(String detail) {
        return Integer.parseInt(detail.substring(1));
    }

    // ------------------------------------------------------------------ objets renvoyés en JSON

    /** Ce que le moniteur sait d'un philosophe. Champs publics : Jackson les écrit directement en JSON. */
    public static class PhilView {
        public final String id;
        public final int index;
        public String mode;
        public String bootId;
        public String state = "THINKING";
        public long lastClock;          // dernière valeur d'horloge reçue (0 = rien reçu encore)
        public long meals;
        public long gaps;
        public long restarts;
        public long fallbacks;
        public String circuitBreaker = "CLOSED";
        public final SortedSet<Integer> heldForks = new TreeSet<>();

        PhilView(String id, int index) {
            this.id = id;
            this.index = index;
        }

        PhilView copy() {
            PhilView c = new PhilView(id, index);
            c.mode = mode;
            c.bootId = bootId;
            c.state = state;
            c.lastClock = lastClock;
            c.meals = meals;
            c.gaps = gaps;
            c.restarts = restarts;
            c.fallbacks = fallbacks;
            c.circuitBreaker = circuitBreaker;
            c.heldForks.addAll(heldForks);
            return c;
        }
    }

    /** Une ligne de l'historique affiché. */
    public record HistoryEntry(String philosopherId, long clock, String type, String detail,
                               long eventTime, long receivedAt, boolean caughtUp, String anomaly) {
    }

    /** Réponse complète de GET /api/state. */
    public record Snapshot(long monitorStartedAt, long received, long caughtUp, long gaps, long duplicates,
                           boolean deadlockSuspected, List<PhilView> philosophers, List<String> alerts) {
    }
}
