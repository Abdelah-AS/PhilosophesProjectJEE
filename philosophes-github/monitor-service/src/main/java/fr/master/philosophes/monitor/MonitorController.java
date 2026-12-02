package fr.master.philosophes.monitor;

import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;

/**
 * API lue par la page du tableau de bord (resources/templates/index.html), qui l'interroge chaque seconde.
 *
 *  GET  /api/state                          état de chaque philosophe + compteurs + alertes
 *  GET  /api/history?philosopher=P1&limit=  derniers événements (le plus récent d'abord)
 *  GET  /api/history/P1/ordered             historique de P1 trié par horloge logique
 *  POST /api/reset                          vide l'affichage
 */
@RestController
@RequestMapping("/api")
public class MonitorController {

    private final MonitorState state;

    public MonitorController(MonitorState state) {
        this.state = state;
    }

    @GetMapping("/state")
    public MonitorState.Snapshot state() {
        return state.snapshot(System.currentTimeMillis());
    }

    /** philosopher absent = tous les philosophes. */
    @GetMapping("/history")
    public List<MonitorState.HistoryEntry> history(@RequestParam(required = false) String philosopher,
                                                   @RequestParam(defaultValue = "80") int limit) {
        return state.history(philosopher, limit);
    }

    @GetMapping("/history/{philosopher}/ordered")
    public List<MonitorState.HistoryEntry> ordered(@PathVariable String philosopher) {
        return state.orderedHistory(philosopher);
    }

    @PostMapping("/reset")
    public Map<String, Object> reset() {
        state.reset();
        return Map.of("reset", true);
    }
}
