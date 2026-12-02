package fr.master.philosophes.monitor;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.client.RestClientException;

@RestController
@RequestMapping("/api/demo")
@ConditionalOnProperty(name = "demo.enabled", havingValue = "true")
class DemoController {
    private final DemoService demo;

    DemoController(DemoService demo) {
        this.demo = demo;
    }

    @PostMapping("/mode/{mode}")
    void mode(@PathVariable DemoService.Mode mode) {
        demo.changeMode(mode);
    }

    @PostMapping("/supervisor/{condition}")
    void supervisor(@PathVariable DemoService.Condition condition) {
        demo.setSupervisor(condition);
    }

    @PostMapping("/locks")
    DemoService.LockComparison compareLocks() {
        return demo.compareLocks();
    }

    @GetMapping("/kafka")
    DemoService.KafkaStatus kafka() {
        return demo.kafkaStatus();
    }

    @PostMapping("/kafka/{action}")
    DemoService.KafkaStatus kafka(@PathVariable DemoService.KafkaAction action) {
        return demo.setKafka(action);
    }

    @ExceptionHandler(RestClientException.class)
    @ResponseStatus(HttpStatus.BAD_GATEWAY)
    String unavailable() {
        return "Un des services de démonstration est indisponible. Vérifiez le lancement Compose puis réessayez.";
    }
}
