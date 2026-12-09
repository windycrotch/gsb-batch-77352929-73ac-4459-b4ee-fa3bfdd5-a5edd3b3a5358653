package com.cheng.game.network.session;

import com.cheng.game.common.error.ErrorCode;
import com.cheng.game.common.protocol.MsgIds;
import com.cheng.game.network.codec.GamePacket;
import com.cheng.game.protocol.SystemNotify;
import io.netty.channel.Channel;
import io.netty.channel.DefaultChannelId;
import io.netty.channel.embedded.EmbeddedChannel;
import org.junit.jupiter.api.Test;
import org.springframework.context.ApplicationEventPublisher;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SessionManagerTest {

    private static final long PLAYER = 42L;

    private final List<PlayerOnlineChangedEvent> events = new CopyOnWriteArrayList<>();
    private final SessionManager manager = new SessionManager(publishingTo(events));

    @Test
    void takeoverNotifiesAndClosesOldConnectionBeforeNewOneIsUsable() {
        EmbeddedChannel old = newChannel();
        EmbeddedChannel fresh = newChannel();

        assertFalse(manager.bind(PLAYER, "nick", old));
        manager.completeLogin(old, null);
        assertTrue(manager.bind(PLAYER, "nick", fresh));

        SystemNotify replaced = readNotify(old);
        assertNotNull(replaced, "old connection must receive REPLACED");
        assertEquals(ErrorCode.REPLACED.code(), replaced.getCode());
        assertFalse(old.isActive(), "old connection must be disconnected after the notice");

        assertTrue(manager.isOwner(PLAYER, fresh));
        assertEquals(1, manager.onlineCount());
        assertEquals(1, manager.activeSessions().size());

        // Offline for the stale channel must not be published; the account stayed online.
        manager.unbind(old);
        assertEquals(List.of(true, true), onlineTransitions());
        assertEquals(1, manager.onlineCount());
    }

    @Test
    void broadcastOnlyReachesBoundConnections() {
        EmbeddedChannel anonymous = newChannel();
        manager.track(anonymous);
        EmbeddedChannel bound = newChannel();
        manager.bind(PLAYER, "nick", bound);

        manager.broadcast(chat("hello"));
        assertNull(readGame(anonymous), "unauthenticated connection must not receive broadcasts");
        assertNull(readGame(bound), "broadcast starts once the login response was flushed");

        manager.completeLogin(bound, null);
        manager.broadcast(chat("hello"));
        assertEquals(MsgIds.CHAT_MSG, readGame(bound).msgId());
    }

    @Test
    void staleChannelCannotInjectChatAfterTakeover() {
        EmbeddedChannel old = newChannel();
        EmbeddedChannel fresh = newChannel();
        manager.bind(PLAYER, "nick", old);
        manager.completeLogin(old, null);
        manager.bind(PLAYER, "nick", fresh);
        manager.completeLogin(fresh, null);

        assertFalse(manager.broadcastFromPlayer(PLAYER, old, chat("stale")),
                "chat from a replaced connection must be rejected");
        assertTrue(manager.broadcastFromPlayer(PLAYER, fresh, chat("fresh")));
        assertEquals(MsgIds.CHAT_MSG, readGame(fresh).msgId());
    }

    @Test
    void kickIsIdempotentAndSilencesThePlayer() {
        EmbeddedChannel channel = newChannel();
        manager.bind(PLAYER, "nick", channel);
        manager.completeLogin(channel, null);

        assertTrue(manager.kick(PLAYER));
        SystemNotify kicked = readNotify(channel);
        assertEquals(ErrorCode.KICKED.code(), kicked.getCode());
        assertFalse(channel.isActive());
        assertEquals(0, manager.onlineCount());

        assertFalse(manager.kick(PLAYER), "second kick must report offline instead of succeeding");
        manager.broadcast(chat("after-kick"));
        assertNull(readGame(channel));
        assertFalse(manager.broadcastFromPlayer(PLAYER, channel, chat("after-kick")));
    }

    @Test
    void reLoginSwitchingAccountsPublishesBothTransitions() {
        EmbeddedChannel channel = newChannel();
        manager.bind(1L, "a", channel);
        manager.bind(2L, "b", channel);
        assertEquals(List.of(true, false, true), onlineTransitions());
        assertTrue(manager.get(1L).isEmpty());
        assertTrue(manager.isOwner(2L, channel));
    }

    @Test
    void concurrentLoginsLeaveExactlyOneWinner() throws Exception {
        int racers = 16;
        ExecutorService pool = Executors.newFixedThreadPool(racers);
        CountDownLatch start = new CountDownLatch(1);
        List<EmbeddedChannel> channels = Collections.synchronizedList(new ArrayList<>());
        for (int i = 0; i < racers; i++) {
            EmbeddedChannel channel = newChannel();
            channels.add(channel);
            pool.execute(() -> {
                try {
                    start.await();
                    manager.bind(PLAYER, "nick", channel);
                    manager.completeLogin(channel, null);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
        }
        start.countDown();
        pool.shutdown();
        assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS));

        assertEquals(1, manager.onlineCount(), "exactly one binding must survive the race");
        assertEquals(1, manager.activeSessions().size());
        Channel winner = manager.get(PLAYER).orElseThrow().getChannel();
        int losers = 0;
        for (EmbeddedChannel channel : channels) {
            if (channel != winner) {
                losers++;
                assertFalse(channel.isActive(), "losing connections must be closed");
            }
        }
        assertEquals(racers - 1, losers);
        manager.broadcast(chat("to-winner"));
        assertEquals(MsgIds.CHAT_MSG, readGame((EmbeddedChannel) winner).msgId());
    }

    @Test
    void concurrentLoginsAndKicksNeverGoNegativeOrDoubleCount() throws Exception {
        int players = 20;
        int rounds = 200;
        ExecutorService pool = Executors.newFixedThreadPool(8);
        for (int i = 0; i < rounds; i++) {
            final long playerId = 1000 + (i % players);
            pool.execute(() -> {
                EmbeddedChannel channel = newChannel();
                manager.bind(playerId, "nick", channel);
                manager.completeLogin(channel, null);
                manager.kick(playerId);
            });
        }
        pool.shutdown();
        assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS));

        assertTrue(manager.onlineCount() >= 0);
        // Replay the projection exactly as PlayerOnlineStateListener does: online adds the
        // player, offline removes it. Adds are idempotent, so a takeover's extra online
        // event (which deliberately has no matching offline) must not inflate the count.
        java.util.Set<Long> projected = new java.util.HashSet<>();
        for (PlayerOnlineChangedEvent event : events) {
            if (event.online()) {
                projected.add(event.playerId());
            } else {
                projected.remove(event.playerId());
            }
            if (!event.online()) {
                assertFalse(projected.contains(event.playerId()),
                        "an offline event must only be emitted when no binding remains");
            }
        }
        assertEquals(manager.onlineCount(), projected.size(),
                "projected online set must match the live bindings");
        assertTrue(manager.onlineCount() <= players, "never more entries than players");
    }

    @Test
    void closeAllDropsEveryBindingWithoutPerPlayerOfflineEvents() {
        EmbeddedChannel a = newChannel();
        EmbeddedChannel b = newChannel();
        manager.bind(1L, "a", a);
        manager.bind(2L, "b", b);
        int before = events.size();

        manager.closeAll();
        a.runPendingTasks();
        b.runPendingTasks();
        assertEquals(0, manager.onlineCount());
        assertEquals(0, manager.activeSessions().size());
        assertEquals(before, events.size(), "shutdown resets the view as a whole, not per player");
        assertFalse(a.isActive());
        assertFalse(b.isActive());
    }

    private List<Boolean> onlineTransitions() {
        return events.stream().map(PlayerOnlineChangedEvent::online).toList();
    }

    private static ApplicationEventPublisher publishingTo(List<PlayerOnlineChangedEvent> sink) {
        return event -> {
            if (event instanceof PlayerOnlineChangedEvent online) {
                sink.add(online);
            }
        };
    }

    private static EmbeddedChannel newChannel() {
        // Unique ids: the default EmbeddedChannelId is shared by all no-arg instances, and
        // DefaultChannelGroup deduplicates by id.
        return new EmbeddedChannel(DefaultChannelId.newInstance());
    }

    private static GamePacket chat(String content) {
        return new GamePacket(MsgIds.CHAT_MSG, content.getBytes());
    }

    private static GamePacket readGame(EmbeddedChannel channel) {
        Object outbound = channel.readOutbound();
        while (outbound != null && !(outbound instanceof GamePacket)) {
            outbound = channel.readOutbound();
        }
        return (GamePacket) outbound;
    }

    private static SystemNotify readNotify(EmbeddedChannel channel) {
        Object outbound = channel.readOutbound();
        while (outbound != null && !(outbound instanceof GamePacket packet)) {
            outbound = channel.readOutbound();
        }
        if (outbound == null) {
            return null;
        }
        GamePacket packet = (GamePacket) outbound;
        return packet.msgId() == MsgIds.SYSTEM_NOTIFY ? parseNotify(packet) : null;
    }

    private static SystemNotify parseNotify(GamePacket packet) {
        try {
            return SystemNotify.parseFrom(packet.payload());
        } catch (Exception e) {
            throw new AssertionError(e);
        }
    }

}
