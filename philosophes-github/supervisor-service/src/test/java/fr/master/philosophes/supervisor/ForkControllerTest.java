package fr.master.philosophes.supervisor;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.web.servlet.MockMvc;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Test d'intégration de l'API REST du superviseur.
 *
 * @SpringBootTest démarre toute l'application (contrôleurs, filtre, ForkTable).
 * MockMvc envoie de fausses requêtes HTTP sans ouvrir de vrai port réseau,
 * et jsonPath("$.granted") lit un champ de la réponse JSON.
 */
@SpringBootTest(properties = "demo.enabled=true")
@AutoConfigureMockMvc
class ForkControllerTest {

    @Autowired
    MockMvc mvc;

    @Autowired
    ForkTable table;

    @Autowired
    ChaosFilter chaos;

    /** Le contexte Spring est partagé entre les tests : on remet tout à zéro avant chacun. */
    @BeforeEach
    void reset() {
        table.reset();
        chaos.setDelayMs(0);
        chaos.setFailRate(0);
    }

    /** P0 prend F1, P1 se la voit refuser, puis P0 la rend. */
    @Test
    void takeThenRefuseThenRelease() throws Exception {
        mvc.perform(post("/forks/1/take").param("philosopher", "P0"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.granted").value(true));
        mvc.perform(get("/forks/1"))
                .andExpect(jsonPath("$.available").value(false))
                .andExpect(jsonPath("$.holder").value("P0"));
        mvc.perform(post("/forks/1/take").param("philosopher", "P1"))
                .andExpect(jsonPath("$.granted").value(false));
        mvc.perform(post("/forks/1/release").param("philosopher", "P0"))
                .andExpect(jsonPath("$.released").value(true));
    }

    /** Partie 3.2 : P0 obtient F0+F1, donc P1 ne peut pas avoir F1+F2. */
    @Test
    void pairLocked() throws Exception {
        mvc.perform(post("/forks/pair/take").param("philosopher", "P0")
                        .param("left", "0").param("right", "1"))
                .andExpect(jsonPath("$.granted").value(true))
                .andExpect(jsonPath("$.locked").value(true));
        mvc.perform(post("/forks/pair/take").param("philosopher", "P1")
                        .param("left", "1").param("right", "2"))
                .andExpect(jsonPath("$.granted").value(false));
    }

    /** Fourchette 42 inexistante -> HTTP 400 (géré par @ExceptionHandler dans ForkController). */
    @Test
    void unknownForkGives400() throws Exception {
        mvc.perform(get("/forks/42")).andExpect(status().isBadRequest());
    }

    /** Partie 4 : avec failRate=100, toutes les requêtes /forks répondent 503. */
    @Test
    void chaosFailRateGives503() throws Exception {
        mvc.perform(post("/admin/chaos").param("failRate", "100")).andExpect(status().isOk());
        mvc.perform(get("/forks/0")).andExpect(status().isServiceUnavailable());
        // les endpoints /admin ne sont pas affectes par le chaos
        mvc.perform(post("/admin/chaos").param("failRate", "0")).andExpect(status().isOk());
        mvc.perform(get("/forks/0")).andExpect(status().isOk());
    }
    @Test
    void demonstrationComparesBothAlgorithmsWithoutChangingTheLiveTable() throws Exception {
        table.takeNaive(1, "P4");
        var result = mvc.perform(post("/internal/demo/locks"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.withoutLock.p0").value(true))
                .andExpect(jsonPath("$.withoutLock.p1").value(true))
                .andReturn();
        var json = new com.fasterxml.jackson.databind.ObjectMapper()
                .readTree(result.getResponse().getContentAsString());
        var locked = json.get("withLock");
        org.junit.jupiter.api.Assertions.assertNotEquals(locked.get("p0"), locked.get("p1"));
        org.junit.jupiter.api.Assertions.assertEquals("P4", table.holderOf(1));
    }
}
