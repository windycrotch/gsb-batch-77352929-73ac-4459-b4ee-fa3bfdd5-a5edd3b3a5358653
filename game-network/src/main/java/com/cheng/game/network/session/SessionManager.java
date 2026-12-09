package com.cheng.game.network.session;

import com.cheng.game.common.error.ErrorCode;
import com.cheng.game.network.codec.GamePacket;
import com.cheng.game.network.codec.SystemNotifies;
import com.cheng.game.protocol.NotifyReason;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.group.ChannelGroup;
import io.netty.channel.group.DefaultChannelGroup;
import io.netty.util.AttributeKey;
import io.netty.util.concurrent.GlobalEventExecutor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Owns the authoritative {@code playerId -> Channel} binding and the set that receives
 * broadcasts.
 *
 * <p>Invariants:
 * <ul>
 *   <li>At most one live binding per player. A newer login replaces (and closes) the older
 *       channel, flushing the replacement notice before the close.
 *   <li>Broadcasts are only written to {@link #boundChannels}: channels that hold a current
 *       authenticated binding and have already received their login response.
 *   <li>Ownership is checked and fan-out happens under the same lock, so a takeover is
 *       atomic against a chat broadcast: a message either fans out completely before the
 *       takeover or is rejected, and a message from a replaced channel never reaches
 *       other players after the takeover has committed.
 *   <li>Online/offline transitions are published only for the channel that owns the
 *       binding at removal time, so a stale channel closing late can never evict the new
 *       connection from the online view.
 * </ul>
 */
@Component
public class SessionManager {

    private static final Logger log = LoggerFactory.getLogger(SessionManager.class);

    public static final AttributeKey<Long> PLAYER_ID = AttributeKey.valueOf("playerId");
    public static final AttributeKey<String> NICKNAME = AttributeKey.valueOf("nickname");

    private final ConcurrentHashMap<Long, PlayerSession> playerSessions = new ConcurrentHashMap<>();
    /** Every open TCP/WebSocket connection, bound or not (used for shutdown/telemetry). */
    private final ChannelGroup connectedChannels = new DefaultChannelGroup(GlobalEventExecutor.INSTANCE);
    /** Channels eligible for broadcast: current binding + login response already flushed. */
    private final ChannelGroup boundChannels = new DefaultChannelGroup(GlobalEventExecutor.INSTANCE);
    // Read lock: concurrent fan-out of a broadcast / ownership checks.
    // Write lock: bind, unbind, kick, closeAll — the structural mutations. A takeover is
    // therefore atomic with respect to fan-out, while independent broadcasts still run in
    // parallel (the global count under load: 200 connections * 5 msg/s must not serialise).
    private final ReentrantReadWriteLock stateLock = new ReentrantReadWriteLock();
    private final AtomicLong kickCount = new AtomicLong();
    private final ApplicationEventPublisher eventPublisher;

    public SessionManager(ApplicationEventPublisher eventPublisher) {
        this.eventPublisher = eventPublisher;
    }

    public void track(Channel channel) {
        connectedChannels.add(channel);
    }

    /**
     * Binds {@code playerId} to {@code channel}, replacing any previous connection for the
     * same account. Returns {@code true} when a previous live connection was replaced.
     *
     * <p>The channel starts receiving broadcasts only after {@link #completeLogin}, which
     * flushes {@code LOGIN_RESP} while atomically joining the broadcast set, so a client
     * never sees a broadcast before its own login success.
     */
    public boolean bind(Long playerId, String nickname, Channel channel) {
        boolean replaced = false;
        stateLock.writeLock().lock();
        try {
            // A connection may switch accounts (e.g. re-login with another token); drop the
            // old binding first so the online view stays exact.
            Long previousPlayerId = channel.attr(PLAYER_ID).get();
            if (previousPlayerId != null && !previousPlayerId.equals(playerId)
                    && removeBinding(previousPlayerId, channel)) {
                eventPublisher.publishEvent(new PlayerOnlineChangedEvent(previousPlayerId, false));
            }

            PlayerSession previous = playerSessions.get(playerId);
            if (previous != null && previous.getChannel() != channel) {
                Channel stale = previous.getChannel();
                boundChannels.remove(stale);
                if (stale.isActive()) {
                    // Stop fan-out to the stale channel *before* telling it that it lost the
                    // binding, then flush the notice before closing: "notify, then disconnect".
                    stale.writeAndFlush(SystemNotifies.of(ErrorCode.REPLACED, NotifyReason.REPLACED))
                            .addListener(ChannelFutureListener.CLOSE);
                    replaced = true;
                }
            }

            channel.attr(PLAYER_ID).set(playerId);
            channel.attr(NICKNAME).set(nickname);
            playerSessions.put(playerId, new PlayerSession(playerId, nickname, channel));
            connectedChannels.add(channel);
            // Publish inside the lock so online/offline events for one player can never
            // interleave and leave a stale marker in the online view.
            eventPublisher.publishEvent(new PlayerOnlineChangedEvent(playerId, true));
        } finally {
            stateLock.writeLock().unlock();
        }
        return replaced;
    }

    /**
     * Atomically joins {@code channel} to the broadcast set and flushes its login response.
     * Holding the write lock for both steps means no broadcast can slip in between "this
     * connection became reachable" and "the client saw login success", so frame ordering on
     * the wire is always LOGIN_RESP before anything else. No-op marking (but still writes)
     * when the channel is not the current owner, e.g. a failed login.
     */
    public void completeLogin(Channel channel, GamePacket loginResponse) {
        stateLock.writeLock().lock();
        try {
            joinBroadcastSet(channel);
            if (loginResponse != null) {
                channel.writeAndFlush(loginResponse);
            }
        } finally {
            stateLock.writeLock().unlock();
        }
    }

    private void joinBroadcastSet(Channel channel) {
        Long playerId = channel.attr(PLAYER_ID).get();
        if (playerId == null) {
            return;
        }
        PlayerSession session = playerSessions.get(playerId);
        if (session != null && session.getChannel() == channel && channel.isActive()) {
            boundChannels.add(channel);
        }
    }


    public void unbind(Channel channel) {
        Long playerId = channel.attr(PLAYER_ID).get();
        stateLock.writeLock().lock();
        try {
            connectedChannels.remove(channel);
            boundChannels.remove(channel);
            if (playerId != null && removeBinding(playerId, channel)) {
                // Only the channel that still owned the binding publishes offline; a stale
                // channel that was replaced earlier must not remove the new connection.
                eventPublisher.publishEvent(new PlayerOnlineChangedEvent(playerId, false));
            }
        } finally {
            stateLock.writeLock().unlock();
        }
    }

    /** Returns {@code true} when the binding was still owned by {@code channel} and removed. */
    private boolean removeBinding(Long playerId, Channel channel) {
        PlayerSession session = playerSessions.get(playerId);
        if (session == null || session.getChannel() != channel) {
            return false;
        }
        playerSessions.remove(playerId, session);
        boundChannels.remove(channel);
        return true;
    }

    public Optional<PlayerSession> get(Long playerId) {
        return Optional.ofNullable(playerSessions.get(playerId));
    }

    public boolean isOwner(Long playerId, Channel channel) {
        PlayerSession session = playerSessions.get(playerId);
        return session != null && session.getChannel() == channel;
    }

    /** Bound players whose connection is still open — the shape of the online view. */
    public List<PlayerSession> activeSessions() {
        stateLock.readLock().lock();
        try {
            List<PlayerSession> result = new ArrayList<>(playerSessions.size());
            for (PlayerSession session : playerSessions.values()) {
                if (session.getChannel().isActive()) {
                    result.add(session);
                }
            }
            return result;
        } finally {
            stateLock.readLock().unlock();
        }
    }

    public int onlineCount() {
        return playerSessions.size();
    }

    public int connectionCount() {
        return connectedChannels.size();
    }

    public long kickCount() {
        return kickCount.get();
    }

    /**
     * Removes the binding and disconnects the player. Returns {@code false} when the player
     * has no live binding, which callers surface as an explicit "offline" result. The
     * kicked channel is out of the broadcast set before the notice is written.
     */
    public boolean kick(Long playerId) {
        stateLock.writeLock().lock();
        try {
            PlayerSession session = playerSessions.remove(playerId);
            if (session == null) {
                return false;
            }
            Channel channel = session.getChannel();
            boundChannels.remove(channel);
            connectedChannels.remove(channel);
            kickCount.incrementAndGet();
            if (channel.isActive()) {
                channel.writeAndFlush(SystemNotifies.of(ErrorCode.KICKED, NotifyReason.KICKED))
                        .addListener(ChannelFutureListener.CLOSE);
            } else {
                channel.close();
            }
            eventPublisher.publishEvent(new PlayerOnlineChangedEvent(playerId, false));
        } finally {
            stateLock.writeLock().unlock();
        }
        return true;
    }

    public void send(Long playerId, GamePacket packet) {
        PlayerSession session = playerSessions.get(playerId);
        if (session != null && session.getChannel().isActive()) {
            session.getChannel().writeAndFlush(packet);
        }
    }

    /** Fan-out to every currently bound, authenticated player. */
    public void broadcast(GamePacket packet) {
        stateLock.readLock().lock();
        try {
            boundChannels.writeAndFlush(packet);
        } finally {
            stateLock.readLock().unlock();
        }
    }

    /**
     * Broadcasts a chat only if {@code channel} still owns {@code playerId}'s binding.
     * Checking and fanning out under one lock makes this atomic with respect to a
     * concurrent takeover and to a concurrent kick.
     */
    public boolean broadcastFromPlayer(Long playerId, Channel channel, GamePacket packet) {
        stateLock.readLock().lock();
        try {
            PlayerSession session = playerSessions.get(playerId);
            if (session == null || session.getChannel() != channel || !channel.isActive()) {
                return false;
            }
            boundChannels.writeAndFlush(packet);
            return true;
        } finally {
            stateLock.readLock().unlock();
        }
    }

    /**
     * Drops every binding and closes every connection. Used by the shutdown path and by
     * tests. Per-player offline events are not published: the caller resets the online view
     * as a whole via {@link OnlineStateResetEvent}.
     */
    public void closeAll() {
        List<Channel> channels;
        stateLock.writeLock().lock();
        try {
            // Clear the bindings first so the channelInactive callbacks triggered by the
            // closes below find no ownership and skip per-player offline events.
            playerSessions.clear();
            channels = new ArrayList<>(connectedChannels);
            boundChannels.clear();
            connectedChannels.clear();
        } finally {
            stateLock.writeLock().unlock();
        }
        for (Channel channel : channels) {
            channel.close();
        }
        log.info("All player sessions closed, {} connection(s) closing; online count reset to 0", channels.size());
    }
}
