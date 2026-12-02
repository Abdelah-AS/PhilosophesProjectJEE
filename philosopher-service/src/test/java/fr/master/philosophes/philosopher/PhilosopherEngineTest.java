package fr.master.philosophes.philosopher;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;

import java.util.Set;

import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/**
 * Tests unitaires de la boucle du philosophe, sans Kafka ni vrai superviseur.
 *
 * Mockito remplace SupervisorClient et EventPublisher par des « mocks » (faux objets) :
 *  - when(...).thenReturn(...) : on choisit ce que le faux superviseur répond ;
 *  - verify(...)               : on vérifie que le philosophe a bien fait tel appel ;
 *  - inOrder(...)              : on vérifie l'ordre des appels.
 * Toutes les durées sont mises à 0 pour que les tests soient instantanés.
 */
class PhilosopherEngineTest {

    private PhilosopherProperties props;
    private SupervisorClient supervisor;
    private EventPublisher events;
    private PhilosopherEngine engine;

    @BeforeEach
    void setUp() {
        props = new PhilosopherProperties();
        props.setIndex(4);
        props.setCount(5);           // P4 : fourchettes F4 et F0
        props.setThinkMinMs(0);
        props.setThinkMaxMs(0);
        props.setEatMinMs(0);
        props.setEatMaxMs(0);
        props.setPauseBetweenForksMs(0);
        props.setRetryWaitMs(1);
        props.setAutostart(false);

        // Faux objets : par défaut ils ne font rien et renvoient null / 0 / ensemble vide
        supervisor = mock(SupervisorClient.class);
        events = mock(EventPublisher.class);
        when(supervisor.forksInDoubt()).thenReturn(Set.of());
        engine = new PhilosopherEngine(props, supervisor, events);
        engine.setRunningForTest(true); // on appelle cycle() nous-mêmes, sans démarrer le thread
    }

    @Test
    @DisplayName("Partie 1 : HUNGRY -> EATING -> DONE, sans jamais appeler le superviseur")
    void independentCycle() throws Exception {
        props.setMode(Mode.INDEPENDENT);
        engine.cycle();

        InOrder order = inOrder(events);
        order.verify(events).publish(eq("HUNGRY"), anyString());
        order.verify(events).publish(eq("EATING"), anyString());
        order.verify(events).publish(eq("DONE"), anyString());
        verify(supervisor, never()).takeFork(anyInt(), anyString());
        assertEquals(1, engine.meals());
    }

    @Test
    @DisplayName("Voisinage circulaire : P4 utilise F4 et F0")
    void forksOfLastPhilosopher() {
        assertEquals(4, props.leftFork());
        assertEquals(0, props.rightFork());
    }

    @Test
    @DisplayName("Partie 2 : interroge puis prend la gauche, puis la droite, et rend les deux")
    void naiveCycle() throws Exception {
        props.setMode(Mode.NAIVE);
        when(supervisor.canTake(anyInt(), eq("P4"))).thenReturn(completedFuture(true));
        when(supervisor.takeFork(anyInt(), eq("P4"))).thenReturn(completedFuture(true));
        when(supervisor.releaseFork(anyInt(), eq("P4"))).thenReturn(completedFuture(true));

        engine.cycle();

        InOrder order = inOrder(supervisor, events);
        order.verify(events).publish(eq("HUNGRY"), anyString());
        order.verify(supervisor).canTake(4, "P4");
        order.verify(supervisor).takeFork(4, "P4");
        order.verify(supervisor).canTake(0, "P4");
        order.verify(supervisor).takeFork(0, "P4");
        order.verify(events).publish(eq("EATING"), anyString());
        verify(supervisor).releaseFork(4, "P4");
        verify(supervisor).releaseFork(0, "P4");
        assertTrue(engine.held().isEmpty());
    }

    @Test
    @DisplayName("Partie 2 : fourchette refusee -> le philosophe redemande jusqu'a l'obtenir")
    void naiveRetriesUntilGranted() throws Exception {
        props.setMode(Mode.NAIVE);
        when(supervisor.canTake(anyInt(), anyString())).thenReturn(completedFuture(true));
        // F4 refusée deux fois, puis accordée à la 3e demande
        when(supervisor.takeFork(eq(4), anyString()))
                .thenReturn(completedFuture(false), completedFuture(false), completedFuture(true));
        when(supervisor.takeFork(eq(0), anyString())).thenReturn(completedFuture(true));
        when(supervisor.releaseFork(anyInt(), anyString())).thenReturn(completedFuture(true));

        engine.cycle();

        verify(supervisor, times(3)).takeFork(eq(4), anyString());
        assertEquals(1, engine.meals());
    }

    @Test
    @DisplayName("Partie 3.2 : une seule demande pour les deux fourchettes")
    void lockedCycle() throws Exception {
        props.setMode(Mode.LOCKED);
        // 1re demande refusée, 2e accordée
        when(supervisor.takePair("P4", 4, 0)).thenReturn(completedFuture(false), completedFuture(true));
        when(supervisor.releasePair("P4", 4, 0)).thenReturn(completedFuture(true));

        engine.cycle();

        verify(supervisor, times(2)).takePair("P4", 4, 0);
        verify(supervisor).releasePair("P4", 4, 0);
        verify(supervisor, never()).takeFork(anyInt(), anyString());
        assertEquals(1, engine.meals());
    }

    @Test
    @DisplayName("Panne : une fourchette 'dans le doute' est liberee au tour suivant")
    void reconcileForksInDoubt() throws Exception {
        props.setMode(Mode.INDEPENDENT);
        // Le client signale que F4 est « dans le doute » (ex. timeout pendant un takeFork)
        when(supervisor.forksInDoubt()).thenReturn(Set.of(4));
        when(supervisor.releaseFork(4, "P4")).thenReturn(completedFuture(true));

        engine.cycle();

        verify(supervisor).releaseFork(4, "P4");
    }

    @Test
    @DisplayName("Arret demande pendant l'attente : pas d'evenement EATING")
    void stopWhileWaiting() throws Exception {
        props.setMode(Mode.LOCKED);
        when(supervisor.takePair(anyString(), anyInt(), anyInt())).thenAnswer(inv -> {
            engine.setRunningForTest(false); // on "arrete" le service pendant qu'il attend
            return completedFuture(false);
        });

        engine.cycle();

        verify(events, never()).publish(eq("EATING"), anyString());
    }
}
