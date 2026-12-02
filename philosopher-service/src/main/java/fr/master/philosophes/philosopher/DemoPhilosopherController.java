package fr.master.philosophes.philosopher;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/internal/demo")
@ConditionalOnProperty(name = "demo.enabled", havingValue = "true")
class DemoPhilosopherController {
    private final PhilosopherEngine engine;

    DemoPhilosopherController(PhilosopherEngine engine) {
        this.engine = engine;
    }

    @PostMapping("/pause")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    void pause() throws InterruptedException {
        engine.pauseForDemo();
    }

    @PostMapping("/start")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    void start(@RequestParam Mode mode) {
        engine.startDemo(mode);
    }
}
