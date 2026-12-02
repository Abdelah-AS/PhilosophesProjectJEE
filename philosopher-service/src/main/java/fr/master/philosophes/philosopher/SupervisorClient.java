package fr.master.philosophes.philosopher;

import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import io.github.resilience4j.retry.annotation.Retry;
import io.github.resilience4j.timelimiter.annotation.TimeLimiter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestTemplate;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Client REST du superviseur, protégé par Resilience4j (TP5).
 *
 * Chaque appel passe par trois couches (ordre par défaut de Resilience4j, de l'extérieur vers l'intérieur) :
 *
 *   Retry( CircuitBreaker( TimeLimiter( appel HTTP ) ) )   --si tout échoue-->   fallback
 *
 *  - TimeLimiter    : on abandonne l'appel au bout de 2 s (superviseur lent).
 *  - CircuitBreaker : après trop d'échecs, on ne contacte plus le superviseur pendant 10 s.
 *  - Retry          : 3 tentatives espacées de 500 ms (panne passagère).
 *  - Fallback       : réponse de secours « pas de fourchette », le philosophe ne plante pas.
 *  (les réglages sont dans application.yml, section resilience4j)
 *
 * Attention, différence avec le TP5 : le fallback est mis sur @Retry, la couche la plus externe.
 * Si on le met sur @CircuitBreaker (couche interne), le fallback répond à chaque tentative :
 * le Retry croit que l'appel a réussi et ne réessaie jamais.
 *
 * Les méthodes renvoient un CompletableFuture car le TimeLimiter ne marche que sur des appels asynchrones.
 * Les annotations fonctionnent grâce à Spring AOP : elles ne s'appliquent que si la méthode
 * est appelée depuis un autre objet (ici PhilosopherEngine).
 */
@Component
public class SupervisorClient {

    /** Nom de l'instance Resilience4j, doit correspondre à « supervisor » dans application.yml. */
    public static final String NAME = "supervisor";
    private static final Logger log = LoggerFactory.getLogger(SupervisorClient.class);

    private final RestTemplate rest;
    private final ExecutorService executor;
    private final EventPublisher events;
    private final String baseUrl;

    /**
     * Fourchettes « dans le doute » : on ne sait pas si le superviseur nous les a données
     * (demande partie en timeout) ou si notre libération lui est bien arrivée.
     * Le philosophe les rendra dès que le superviseur répondra à nouveau.
     */
    private final Set<Integer> forksInDoubt = ConcurrentHashMap.newKeySet();
    private final AtomicLong fallbackCount = new AtomicLong();
    private volatile String lastFallback = "";

    public SupervisorClient(RestTemplate rest, ExecutorService supervisorCallExecutor, EventPublisher events,
                            @Value("${supervisor.url}") String baseUrl) {
        this.rest = rest;
        this.executor = supervisorCallExecutor;
        this.events = events;
        this.baseUrl = baseUrl;
    }

    // --------------------------------------------------------------- partie 2 : une fourchette à la fois

    /** La fourchette est-elle libre (ou déjà à moi) ? */
    @Retry(name = NAME, fallbackMethod = "canTakeFallback")
    @CircuitBreaker(name = NAME)
    @TimeLimiter(name = NAME)
    public CompletableFuture<Boolean> canTake(int fork, String me) {
        // supplyAsync : l'appel HTTP s'exécute dans un thread de l'executor
        return CompletableFuture.supplyAsync(() -> {
            Map<?, ?> r = rest.getForObject(baseUrl + "/forks/{id}", Map.class, fork);
            return Boolean.TRUE.equals(r.get("available")) || me.equals(r.get("holder"));
        }, executor);
    }

    /** Demande la fourchette. Renvoie true si le superviseur l'accorde. */
    @Retry(name = NAME, fallbackMethod = "takeForkFallback")
    @CircuitBreaker(name = NAME)
    @TimeLimiter(name = NAME)
    public CompletableFuture<Boolean> takeFork(int fork, String me) {
        return CompletableFuture.supplyAsync(() -> {
            Map<?, ?> r = rest.postForObject(baseUrl + "/forks/{id}/take?philosopher={p}", null, Map.class, fork, me);
            boolean granted = Boolean.TRUE.equals(r.get("granted"));
            if (granted) forksInDoubt.remove(fork); // on sait maintenant qu'elle est à nous
            return granted;
        }, executor);
    }

    /** Rend la fourchette. Renvoie true si le superviseur a bien reçu la demande. */
    @Retry(name = NAME, fallbackMethod = "releaseForkFallback")
    @CircuitBreaker(name = NAME)
    @TimeLimiter(name = NAME)
    public CompletableFuture<Boolean> releaseFork(int fork, String me) {
        return CompletableFuture.supplyAsync(() -> {
            rest.postForObject(baseUrl + "/forks/{id}/release?philosopher={p}", null, Map.class, fork, me);
            forksInDoubt.remove(fork);
            return true;
        }, executor);
    }

    // --------------------------------------------------------------- partie 3.2 : les deux d'un coup

    @Retry(name = NAME, fallbackMethod = "takePairFallback")
    @CircuitBreaker(name = NAME)
    @TimeLimiter(name = NAME)
    public CompletableFuture<Boolean> takePair(String me, int left, int right) {
        return CompletableFuture.supplyAsync(() -> {
            Map<?, ?> r = rest.postForObject(
                    baseUrl + "/forks/pair/take?philosopher={p}&left={l}&right={r}&locked=true",
                    null, Map.class, me, left, right);
            boolean granted = Boolean.TRUE.equals(r.get("granted"));
            if (granted) {
                forksInDoubt.remove(left);
                forksInDoubt.remove(right);
            }
            return granted;
        }, executor);
    }

    @Retry(name = NAME, fallbackMethod = "releasePairFallback")
    @CircuitBreaker(name = NAME)
    @TimeLimiter(name = NAME)
    public CompletableFuture<Boolean> releasePair(String me, int left, int right) {
        return CompletableFuture.supplyAsync(() -> {
            rest.postForObject(baseUrl + "/forks/pair/release?philosopher={p}&left={l}&right={r}",
                    null, Map.class, me, left, right);
            forksInDoubt.remove(left);
            forksInDoubt.remove(right);
            return true;
        }, executor);
    }

    // --------------------------------------------------------------- fallbacks (mode dégradé)
    //
    // Règle Resilience4j : un fallback a les MÊMES paramètres que la méthode protégée,
    // plus un Throwable à la fin (la cause de l'échec). Il est appelé quand toutes les tentatives ont échoué.
    // Tous répondent « false » : pas de fourchette, le philosophe réessaiera plus tard.

    public CompletableFuture<Boolean> canTakeFallback(int fork, String me, Throwable t) {
        return degraded("canTake F" + fork, t);
    }

    public CompletableFuture<Boolean> takeForkFallback(int fork, String me, Throwable t) {
        forksInDoubt.add(fork); // le superviseur l'a peut-être accordée malgré le timeout
        return degraded("takeFork F" + fork, t);
    }

    public CompletableFuture<Boolean> releaseForkFallback(int fork, String me, Throwable t) {
        forksInDoubt.add(fork); // à rendre plus tard
        return degraded("releaseFork F" + fork, t);
    }

    public CompletableFuture<Boolean> takePairFallback(String me, int left, int right, Throwable t) {
        forksInDoubt.add(left);
        forksInDoubt.add(right);
        return degraded("takePair F" + left + "+F" + right, t);
    }

    public CompletableFuture<Boolean> releasePairFallback(String me, int left, int right, Throwable t) {
        forksInDoubt.add(left);
        forksInDoubt.add(right);
        return degraded("releasePair F" + left + "+F" + right, t);
    }

    /** Partie commune à tous les fallbacks : compter, journaliser, prévenir le moniteur, répondre false. */
    private CompletableFuture<Boolean> degraded(String operation, Throwable t) {
        fallbackCount.incrementAndGet();
        String cause = t.getClass().getSimpleName();
        lastFallback = operation + " -> " + cause;
        log.warn("[FALLBACK] {} : superviseur injoignable ({}), mode degrade", operation, cause);
        events.publish("FALLBACK", lastFallback);
        return CompletableFuture.completedFuture(false);
    }

    public Set<Integer> forksInDoubt() {
        return Set.copyOf(forksInDoubt); // copie : l'appelant ne peut pas modifier notre ensemble
    }

    public long fallbackCount() {
        return fallbackCount.get();
    }

    public String lastFallback() {
        return lastFallback;
    }
}
