package fr.master.philosophes.philosopher;

import com.sun.net.httpserver.HttpServer;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests de résilience (partie 4) du client du superviseur.
 *
 * On démarre un faux superviseur : un petit serveur HTTP fourni par le JDK (com.sun.net.httpserver).
 * Son comportement se change pendant le test : normal, lent (répond en 3 s) ou en panne (HTTP 503).
 * On vérifie le timeout, le nombre de tentatives du Retry, l'ouverture puis la fermeture du
 * Circuit Breaker, et le fallback.
 *
 * @SpringBootTest est nécessaire : les annotations Resilience4j ne marchent que dans un contexte Spring.
 */
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.NONE,
        properties = {
                "philosopher.autostart=false",
                // en test on raccourcit l'attente en etat OPEN pour ne pas attendre 10 s
                "resilience4j.circuitbreaker.instances.supervisor.wait-duration-in-open-state=1s"
        })
class SupervisorClientResilienceTest {

    enum Behaviour { OK, SLOW, DOWN }

    static volatile Behaviour behaviour = Behaviour.OK;
    /** Nombre de requêtes réellement reçues par le faux superviseur. */
    static final AtomicInteger hits = new AtomicInteger();
    static final HttpServer server;

    // Bloc static : le serveur démarre avant Spring, pour que son port soit connu dans props() ci-dessous.
    // Port 0 = le système choisit un port libre.
    static {
        try {
            server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
        server.setExecutor(Executors.newCachedThreadPool());
        server.createContext("/forks", exchange -> {
            hits.incrementAndGet();
            if (behaviour == Behaviour.SLOW) {
                try { Thread.sleep(3000); } catch (InterruptedException ignored) { }
            }
            int code = behaviour == Behaviour.DOWN ? 503 : 200;
            byte[] body = (code == 200
                    ? "{\"granted\":true,\"available\":true,\"released\":true}"
                    : "{\"error\":\"down\"}").getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(code, body.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(body);
            }
        });
        server.start();
    }

    /** Donne à l'application l'adresse du faux superviseur (remplace supervisor.url de application.yml). */
    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        registry.add("supervisor.url", () -> "http://localhost:" + server.getAddress().getPort());
    }

    @AfterAll
    static void stopServer() {
        server.stop(0);
    }

    @MockBean
    EventPublisher events; // remplace le vrai EventPublisher : pas besoin de Kafka dans ce test

    @Autowired
    SupervisorClient client;

    @Autowired
    CircuitBreakerRegistry registry;

    CircuitBreaker cb;

    @BeforeEach
    void reset() {
        behaviour = Behaviour.OK;
        hits.set(0);
        cb = registry.circuitBreaker(SupervisorClient.NAME);
        cb.reset(); // le circuit breaker est partagé entre les tests : on le remet à CLOSED
    }

    @Test
    @DisplayName("Superviseur normal : 1 seul appel, fourchette accordee")
    void normalCall() {
        long before = client.fallbackCount(); // compteur cumule sur tous les tests du contexte Spring
        assertTrue(client.takeFork(1, "P0").join());
        assertEquals(1, hits.get());
        assertEquals(before, client.fallbackCount(), "aucun fallback");
    }

    @Test
    @DisplayName("Retry : superviseur en panne -> 3 tentatives puis fallback")
    void retryThenFallback() {
        behaviour = Behaviour.DOWN;
        long before = client.fallbackCount();

        assertFalse(client.takeFork(2, "P0").join(), "fallback = fourchette refusee");

        assertEquals(3, hits.get(), "max-attempts = 3");
        assertEquals(before + 1, client.fallbackCount());
        assertTrue(client.forksInDoubt().contains(2), "la fourchette est marquee 'dans le doute'");
    }

    @Test
    @DisplayName("Timeout : superviseur lent (3 s) -> abandon a 2 s par tentative, puis fallback")
    void timeout() {
        behaviour = Behaviour.SLOW;
        long start = System.currentTimeMillis();

        assertFalse(client.canTake(0, "P0").join());

        long elapsed = System.currentTimeMillis() - start;
        // 3 tentatives x 2 s + 2 attentes de 0,5 s  ~= 7 s  (et pas 3 x 3 s = 9 s)
        assertTrue(elapsed >= 5500 && elapsed < 8800, "duree observee : " + elapsed + " ms");
    }

    @Test
    @DisplayName("Circuit Breaker : OPEN apres trop d'echecs, plus aucun appel, puis HALF_OPEN -> CLOSED")
    void circuitBreakerLifecycle() throws Exception {
        behaviour = Behaviour.DOWN;
        client.takeFork(0, "P0").join();   // 3 echecs
        client.takeFork(0, "P0").join();   // 2 echecs de plus -> 5 appels, 100 % d'echec -> OPEN
        assertEquals(CircuitBreaker.State.OPEN, cb.getState());

        int hitsWhenOpen = hits.get();
        assertFalse(client.takeFork(0, "P0").join(), "OPEN -> fallback immediat");
        assertEquals(hitsWhenOpen, hits.get(), "OPEN : le superviseur n'est meme plus contacte");

        // Le superviseur redemarre
        behaviour = Behaviour.OK;
        Thread.sleep(1500); // > wait-duration-in-open-state (1 s en test)
        assertEquals(CircuitBreaker.State.HALF_OPEN, cb.getState());

        assertTrue(client.takeFork(0, "P0").join());
        assertTrue(client.takeFork(0, "P0").join()); // 2 appels de test reussis
        assertEquals(CircuitBreaker.State.CLOSED, cb.getState());
    }
}
