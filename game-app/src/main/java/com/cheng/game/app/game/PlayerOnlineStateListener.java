package com.cheng.game.app.game;

import com.cheng.game.app.service.UserAuthService;
import com.cheng.game.network.session.OnlineStateResetEvent;
import com.cheng.game.network.session.PlayerOnlineChangedEvent;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * Projects the authoritative in-memory session bindings onto the shared (Redis) online set.
 *
 * <p>Session events are published while the session state lock is held. Rather than doing
 * network I/O inside that lock (which would serialize logins/kicks on the Redis latency and
 * threaten the per-login time budget), this listener enqueues them on a single worker thread.
 * Publish order == enqueue order == apply order, so the per-player invariants still hold:
 * {@code online} for a binding is always applied before the {@code offline} that removes it,
 * and {@code offline} is only emitted when no live binding remains. A takeover therefore
 * never leaves a stale offline marker in the shared set.
 *
 * <p>The operator view reads its count from the in-memory sessions, so it is exact even if
 * Redis temporarily lags; the shared set exists for cross-process visibility and is rebuilt
 * from zero on startup.
 */
@Component
public class PlayerOnlineStateListener {

    private static final Logger log = LoggerFactory.getLogger(PlayerOnlineStateListener.class);

    private final UserAuthService userAuthService;
    private final ExecutorService worker = Executors.newSingleThreadExecutor(r -> {
        Thread thread = new Thread(r, "online-state-writer");
        thread.setDaemon(true);
        return thread;
    });

    public PlayerOnlineStateListener(UserAuthService userAuthService) {
        this.userAuthService = userAuthService;
    }

    @EventListener
    public void onOnlineChanged(PlayerOnlineChangedEvent event) {
        if (!submit(() -> apply(event))) {
            // The writer is already shut down (shutdown path): apply inline so the projection
            // does not silently lose the last transition.
            apply(event);
        }
    }

    @EventListener
    public void onStateReset(OnlineStateResetEvent event) {
        if (!submit(this::clear)) {
            clear();
        }
    }

    private boolean submit(Runnable task) {
        try {
            worker.execute(task);
            return true;
        } catch (java.util.concurrent.RejectedExecutionException e) {
            return false;
        }
    }

    private void apply(PlayerOnlineChangedEvent event) {
        try {
            if (event.online()) {
                userAuthService.markOnline(event.playerId());
            } else {
                userAuthService.markOffline(event.playerId());
            }
        } catch (RuntimeException e) {
            log.warn("Failed to update online set playerId={} online={}: {}",
                    event.playerId(), event.online(), e.toString());
        }
    }

    private void clear() {
        try {
            userAuthService.clearOnline();
            log.info("Online set reset");
        } catch (RuntimeException e) {
            log.warn("Failed to clear online set: {}", e.toString());
        }
    }

    @PreDestroy
    public void shutdown() {
        worker.shutdown();
        try {
            if (!worker.awaitTermination(5, TimeUnit.SECONDS)) {
                worker.shutdownNow();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            worker.shutdownNow();
        }
    }
}
