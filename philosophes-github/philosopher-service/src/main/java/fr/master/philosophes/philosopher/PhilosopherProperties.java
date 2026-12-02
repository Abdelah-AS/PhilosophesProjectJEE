package fr.master.philosophes.philosopher;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Configuration d'un philosophe, lue dans la section « philosopher: » de application.yml
 * (elle-même remplie par les variables d'environnement de docker-compose.yml).
 *
 * Spring remplit les champs grâce aux setters : « think-min-ms » dans le YAML -> setThinkMinMs().
 */
@ConfigurationProperties(prefix = "philosopher")
public class PhilosopherProperties {

    /** Numéro du philosophe : 0, 1, 2... Son identifiant est "P" + index. */
    private int index = 0;
    /** Nombre de philosophes autour de la table (= nombre de fourchettes). */
    private int count = 5;
    private volatile Mode mode = Mode.INDEPENDENT;

    /** Durées tirées au hasard entre min et max, en millisecondes. */
    private long thinkMinMs = 1000;
    private long thinkMaxMs = 3000;
    private long eatMinMs = 1000;
    private long eatMaxMs = 3000;

    /** Partie 2 : pause entre la 1re et la 2e fourchette. Plus elle est longue, plus l'interblocage est probable. */
    private long pauseBetweenForksMs = 500;
    /** Attente avant de redemander une fourchette refusée. */
    private long retryWaitMs = 300;

    /** Démarrer la boucle tout seul au lancement (on met false dans les tests). */
    private boolean autostart = true;
    /** Topic Kafka où sont publiés les événements. */
    private String topic = "philosopher-events";

    public String id() {
        return "P" + index;
    }

    /** Fourchette gauche du philosophe i : F_i */
    public int leftFork() {
        return index;
    }

    /** Fourchette droite du philosophe i : F_(i+1) modulo N. Le dernier partage F0 avec le premier. */
    public int rightFork() {
        return (index + 1) % count;
    }

    // Getters / setters utilisés par Spring pour remplir la configuration.
    public int getIndex() { return index; }
    public void setIndex(int index) { this.index = index; }
    public int getCount() { return count; }
    public void setCount(int count) { this.count = count; }
    public Mode getMode() { return mode; }
    public void setMode(Mode mode) { this.mode = mode; }
    public long getThinkMinMs() { return thinkMinMs; }
    public void setThinkMinMs(long v) { this.thinkMinMs = v; }
    public long getThinkMaxMs() { return thinkMaxMs; }
    public void setThinkMaxMs(long v) { this.thinkMaxMs = v; }
    public long getEatMinMs() { return eatMinMs; }
    public void setEatMinMs(long v) { this.eatMinMs = v; }
    public long getEatMaxMs() { return eatMaxMs; }
    public void setEatMaxMs(long v) { this.eatMaxMs = v; }
    public long getPauseBetweenForksMs() { return pauseBetweenForksMs; }
    public void setPauseBetweenForksMs(long v) { this.pauseBetweenForksMs = v; }
    public long getRetryWaitMs() { return retryWaitMs; }
    public void setRetryWaitMs(long v) { this.retryWaitMs = v; }
    public boolean isAutostart() { return autostart; }
    public void setAutostart(boolean autostart) { this.autostart = autostart; }
    public String getTopic() { return topic; }
    public void setTopic(String topic) { this.topic = topic; }
}
