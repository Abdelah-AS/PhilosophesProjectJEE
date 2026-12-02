package fr.master.philosophes.supervisor;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;

/**
 * API REST du superviseur, appelée par les philosophes.
 *
 *  GET  /forks                          état de toutes les fourchettes
 *  GET  /forks/{id}                     la fourchette est-elle libre ? qui la tient ?
 *  POST /forks/{id}/take?philosopher=   prendre UNE fourchette (partie 2, naïf)
 *  POST /forks/{id}/release?philosopher=
 *  POST /forks/pair/take?philosopher=&left=&right=&locked=true|false   (partie 3)
 *  POST /forks/pair/release?philosopher=&left=&right=
 *
 * Le contrôleur ne contient aucune logique : il appelle ForkTable et écrit un log.
 */
@RestController
@RequestMapping("/forks")
public class ForkController {

    private static final Logger log = LoggerFactory.getLogger(ForkController.class);

    private final ForkTable table;

    /** Spring injecte automatiquement le bean ForkTable créé dans SupervisorApplication. */
    public ForkController(ForkTable table) {
        this.table = table;
    }

    @GetMapping
    public List<ForkTable.ForkState> all() {
        return table.snapshot();
    }

    @GetMapping("/{id}")
    public ForkTable.ForkState one(@PathVariable int id) {
        return new ForkTable.ForkState(id, table.isAvailable(id), table.holderOf(id));
    }

    @PostMapping("/{id}/take")
    public Map<String, Object> take(@PathVariable int id, @RequestParam String philosopher) {
        boolean granted = table.takeNaive(id, philosopher);
        log.info("[TAKE] {} demande F{} -> {}", philosopher, id, granted ? "ACCORDEE" : "REFUSEE");
        return Map.of("fork", id, "philosopher", philosopher, "granted", granted);
    }

    @PostMapping("/{id}/release")
    public Map<String, Object> release(@PathVariable int id, @RequestParam String philosopher) {
        boolean released = table.release(id, philosopher);
        log.info("[RELEASE] {} rend F{} -> {}", philosopher, id, released ? "OK" : "ignore (pas detenteur)");
        return Map.of("fork", id, "philosopher", philosopher, "released", released);
    }

    /** locked=true : version avec verrou (3.2) ; locked=false : version sans verrou (3.1). */
    @PostMapping("/pair/take")
    public Map<String, Object> takePair(@RequestParam String philosopher,
                                        @RequestParam int left,
                                        @RequestParam int right,
                                        @RequestParam(defaultValue = "true") boolean locked) {
        boolean granted = locked
                ? table.takePairLocked(philosopher, left, right)
                : table.takePairNaive(philosopher, left, right);
        log.info("[PAIR{}] {} demande F{}+F{} -> {}", locked ? "-LOCK" : "-NAIF",
                philosopher, left, right, granted ? "ACCORDEES" : "REFUSEES");
        return Map.of("philosopher", philosopher, "left", left, "right", right,
                "locked", locked, "granted", granted);
    }

    @PostMapping("/pair/release")
    public Map<String, Object> releasePair(@RequestParam String philosopher,
                                           @RequestParam int left,
                                           @RequestParam int right) {
        boolean l = table.release(left, philosopher);
        boolean r = table.release(right, philosopher);
        log.info("[PAIR-RELEASE] {} rend F{}+F{}", philosopher, left, right);
        return Map.of("philosopher", philosopher, "releasedLeft", l, "releasedRight", r);
    }

    /** Numéro de fourchette invalide (exception levée par ForkTable.check) -> réponse HTTP 400. */
    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<Map<String, String>> badRequest(IllegalArgumentException e) {
        return ResponseEntity.badRequest().body(Map.of("error", e.getMessage()));
    }
}
