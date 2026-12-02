package fr.master.philosophes.philosopher;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;

/**
 * Point d'entrée d'un philosophe.
 *
 * On lance plusieurs fois ce même service (P0, P1, ... P4), chacun avec un PHILOSOPHER_INDEX différent.
 * @EnableConfigurationProperties : demande à Spring de remplir PhilosopherProperties
 * à partir de la section « philosopher: » de application.yml.
 */
@SpringBootApplication
@EnableConfigurationProperties(PhilosopherProperties.class)
public class PhilosopherApplication {

    public static void main(String[] args) {
        SpringApplication.run(PhilosopherApplication.class, args);
    }
}
