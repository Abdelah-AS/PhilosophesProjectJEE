package fr.master.philosophes.supervisor;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;

/**
 * Point d'entrée du superviseur (partie 2).
 *
 * Le superviseur est le seul service qui connaît l'état des fourchettes.
 * Les philosophes l'appellent en REST pour prendre et rendre leurs fourchettes.
 */
@SpringBootApplication
public class SupervisorApplication {

    public static void main(String[] args) {
        SpringApplication.run(SupervisorApplication.class, args);
    }

    /**
     * Crée l'unique table des fourchettes, partagée par tous les contrôleurs.
     * Les valeurs viennent de application.yml (5 fourchettes par défaut, pas de pause).
     */
    @Bean
    public ForkTable forkTable(@Value("${supervisor.forks:5}") int forks,
                               @Value("${supervisor.race-window-ms:0}") long raceWindowMs) {
        return new ForkTable(forks, raceWindowMs);
    }
}
