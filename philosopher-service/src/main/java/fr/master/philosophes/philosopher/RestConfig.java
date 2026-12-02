package fr.master.philosophes.philosopher;

import org.springframework.boot.web.client.RestTemplateBuilder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.client.RestTemplate;

import java.time.Duration;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/** Création des objets utilisés pour appeler le superviseur en HTTP. */
@Configuration
public class RestConfig {

    /**
     * Client HTTP avec des timeouts réseau de base.
     * Le vrai timeout (2 s) est géré par le TimeLimiter de Resilience4j ;
     * les 5 s ici ne servent que de sécurité pour ne pas bloquer un thread indéfiniment.
     */
    @Bean
    public RestTemplate restTemplate(RestTemplateBuilder builder) {
        return builder
                .setConnectTimeout(Duration.ofSeconds(1))
                .setReadTimeout(Duration.ofSeconds(5))
                .build();
    }

    /**
     * Groupe de threads qui exécutent les appels HTTP en arrière-plan.
     * Nécessaire car le TimeLimiter ne peut couper qu'un appel asynchrone (CompletableFuture).
     * destroyMethod : les threads sont arrêtés quand l'application s'arrête.
     */
    @Bean(destroyMethod = "shutdownNow")
    public ExecutorService supervisorCallExecutor() {
        return Executors.newFixedThreadPool(8);
    }
}
