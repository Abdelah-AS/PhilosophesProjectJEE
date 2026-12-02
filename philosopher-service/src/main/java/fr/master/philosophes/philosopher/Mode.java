package fr.master.philosophes.philosopher;

/** Les trois versions du projet. On choisit au lancement avec la variable PHILOSOPHER_MODE. */
public enum Mode {
    /** Partie 1 : philosophes gâtés, chacun a ses propres fourchettes, aucun superviseur. */
    INDEPENDENT,
    /** Partie 2 : superviseur naïf, une fourchette après l'autre -> interblocage possible. */
    NAIVE,
    /** Partie 3.2 : les deux fourchettes sont réservées en une seule opération protégée par un verrou. */
    LOCKED
}
