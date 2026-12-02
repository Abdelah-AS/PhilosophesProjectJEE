package fr.master.philosophes.supervisor;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Simulation de pannes (partie 4), réglable à chaud par POST /admin/chaos.
 *
 * Un filtre HTTP s'exécute avant le contrôleur, pour chaque requête.
 * Il ne s'applique qu'aux appels /forks/** :
 *  - delayMs  : chaque requête attend ce délai          -> superviseur LENT (on voit le timeout)
 *  - failRate : % de requêtes qui répondent HTTP 503    -> superviseur EN PANNE (retry, circuit breaker)
 *
 * Pour un arrêt complet, on utilise simplement « docker compose stop supervisor ».
 */
@Component
public class ChaosFilter extends OncePerRequestFilter {

    // volatile : modifiées par le thread de /admin/chaos, lues par les threads des requêtes /forks
    private volatile long delayMs = 0;
    private volatile int failRate = 0;

    /** Le filtre est ignoré pour tout ce qui n'est pas /forks (donc /admin reste toujours accessible). */
    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        return !request.getRequestURI().startsWith("/forks");
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        // 1. Superviseur lent
        if (delayMs > 0) {
            try {
                Thread.sleep(delayMs);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        // 2. Superviseur en panne : on tire un nombre entre 0 et 99, on échoue s'il est < failRate
        if (ThreadLocalRandom.current().nextInt(100) < failRate) {
            response.setStatus(503);
            response.setContentType("application/json");
            response.getWriter().write("{\"error\":\"panne simulee (chaos)\"}");
            return; // on ne passe pas au contrôleur
        }
        // 3. Sinon, la requête continue normalement vers le ForkController
        chain.doFilter(request, response);
    }

    public long getDelayMs() {
        return delayMs;
    }

    public void setDelayMs(long delayMs) {
        this.delayMs = Math.max(0, delayMs);
    }

    public int getFailRate() {
        return failRate;
    }

    /** Pourcentage borné entre 0 et 100. */
    public void setFailRate(int failRate) {
        this.failRate = Math.max(0, Math.min(100, failRate));
    }
}
