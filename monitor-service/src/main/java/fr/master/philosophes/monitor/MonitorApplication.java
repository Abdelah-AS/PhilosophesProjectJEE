package fr.master.philosophes.monitor;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Point d'entrée du moniteur (partie 1).
 * Il lit les événements des philosophes dans Kafka et les affiche sur une page web (http://localhost:8080).
 */
@SpringBootApplication
public class MonitorApplication {

    public static void main(String[] args) {
        SpringApplication.run(MonitorApplication.class, args);
    }

    /**
     * L'état du moniteur, créé une seule fois.
     * On lui donne l'heure de démarrage : un événement plus ancien a donc été émis
     * pendant que le moniteur était arrêté (événement « rattrapé »).
     */
    @Bean
    public MonitorState monitorState() {
        return new MonitorState(System.currentTimeMillis());
    }

    /**
     * Crée le topic s'il n'existe pas encore : 3 partitions, 1 copie (un seul broker Kafka).
     * La clé du message (l'id du philosophe) décide de la partition.
     */
    @Bean
    public NewTopic philosopherEventsTopic(@Value("${monitor.topic}") String topic) {
        return TopicBuilder.name(topic).partitions(3).replicas(1).build();
    }
}
