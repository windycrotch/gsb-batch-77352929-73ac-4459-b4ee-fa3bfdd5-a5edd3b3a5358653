package com.cheng.game.network.session;

/**
 * Published synchronously whenever a player transitions to online (bound) or offline
 * (kicked, disconnected, replaced binding removed). Carries {@code online=false} only
 * for the connection that actually owns the binding at removal time, so a stale channel
 * closing after a takeover can never evict the new connection from the online view.
 */
public record PlayerOnlineChangedEvent(Long playerId, boolean online) {
}
