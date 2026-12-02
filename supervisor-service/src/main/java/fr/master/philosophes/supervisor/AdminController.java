package fr.master.philosophes.supervisor;

import org.springframework.web.bind.annotation.*;

import java.util.Map;

/**
 * Endpoints d'administration, utilisés par les scripts de démo (pas par les philosophes).
 * Ils ne passent pas par le ChaosFilter : ils restent utilisables même quand on simule une panne.
 */
@RestController
@RequestMapping("/admin")
public class AdminController {

    private final ForkTable table;
    private final ChaosFilter chaos;

    public AdminController(ForkTable table, ChaosFilter chaos) {
        this.table = table;
        this.chaos = chaos;
    }

    /** Affiche les réglages de panne actuels. */
    @GetMapping("/chaos")
    public Map<String, Object> getChaos() {
        return Map.of("delayMs", chaos.getDelayMs(), "failRate", chaos.getFailRate(),
                "raceWindowMs", table.getRaceWindowMs());
    }

    /**
     * Change les réglages de panne sans redémarrer.
     * Exemples : ?delayMs=3000 (lent)  ?failRate=100 (en panne)  ?delayMs=0&failRate=0 (normal)
     * Un paramètre absent n'est pas modifié.
     */
    @PostMapping("/chaos")
    public Map<String, Object> setChaos(@RequestParam(required = false) Long delayMs,
                                        @RequestParam(required = false) Integer failRate,
                                        @RequestParam(required = false) Long raceWindowMs) {
        if (delayMs != null) chaos.setDelayMs(delayMs);
        if (failRate != null) chaos.setFailRate(failRate);
        if (raceWindowMs != null) table.setRaceWindowMs(raceWindowMs);
        return getChaos();
    }

    /** Libère toutes les fourchettes (pour sortir d'un interblocage pendant la démo). */
    @PostMapping("/reset")
    public Map<String, Object> reset() {
        table.reset();
        return Map.of("reset", true);
    }

    /** Nombre de demandes accordées / refusées, et état des fourchettes. */
    @GetMapping("/stats")
    public Map<String, Object> stats() {
        return Map.of("granted", table.grantCount(), "refused", table.refusalCount(),
                "forks", table.snapshot());
    }
}
