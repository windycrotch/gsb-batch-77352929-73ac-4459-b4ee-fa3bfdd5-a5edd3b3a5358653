package com.cheng.game.network.harness;

import com.cheng.game.common.error.ErrorCode;
import com.cheng.game.common.protocol.MsgIds;
import com.cheng.game.network.codec.GamePacket;
import com.cheng.game.network.codec.MessageRegistry;
import com.cheng.game.network.config.NettyServerProperties;
import com.cheng.game.network.handler.GameHandler;
import com.cheng.game.network.handler.GameMessageController;
import com.cheng.game.network.handler.GameServerHandler;
import com.cheng.game.network.handler.MessageDispatcher;
import com.cheng.game.network.limit.GameRateLimiter;
import com.cheng.game.network.metric.GameMetrics;
import com.cheng.game.network.server.GameBusinessExecutor;
import com.cheng.game.network.server.NettyServerLifecycle;
import com.cheng.game.network.server.TcpChannelInitializer;
import com.cheng.game.network.server.WebSocketChannelInitializer;
import com.cheng.game.network.session.SessionManager;
import com.cheng.game.protocol.ChatMessage;
import com.cheng.game.protocol.ChatRequest;
import com.cheng.game.protocol.HeartbeatRequest;
import com.cheng.game.protocol.HeartbeatResponse;
import com.cheng.game.protocol.LoginRequest;
import com.cheng.game.protocol.LoginResponse;
import com.cheng.game.protocol.NotifyReason;
import com.cheng.game.protocol.SystemNotify;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;

import java.io.IOException;
import java.net.ServerSocket;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Multi-connection harness over the real Netty pipeline: decoder/encoder, dispatcher,
 * business executor, rate limiter, {@link SessionManager}, lifecycle. It needs no database
 * or Redis, so it can validate connection-lifecycle ordering and latency budgets anywhere.
 *
 * <p>Opt in with {@code -DrunHarness=true}; latency tests additionally need
 * {@code -DrunPerfHarness=true} because they are timing sensitive.
 */
@EnabledIfSystemProperty(named = "runHarness", matches = "true")
class MultiConnectionHarness {

    private static final String NICK_PREFIX = "ph-";
    private static final String TOKEN_PREFIX = "harness-token-";

    private final AtomicLong ids = new AtomicLong();
    private final Map<Long, String> nicknames = new ConcurrentHashMap<>();
    private final Map<Long, Long> bindCompletedNanos = new ConcurrentHashMap<>();

    private AnnotationConfigApplicationContext context;
    private SessionManager sessionManager;
    private NettyServerLifecycle lifecycle;
    private int tcpPort;

    @BeforeEach
    void startServer() throws Exception {
        int tcp = freePort();
        int ws = freePort();
        context = new AnnotationConfigApplicationContext();
        context.registerBean(SessionManager.class);
        // Configure ports before refresh: NettyServerLifecycle is a SmartLifecycle and is
        // started automatically during refresh, so it must already see the test ports.
        context.registerBean(NettyServerProperties.class, () -> {
            NettyServerProperties properties = new NettyServerProperties();
            properties.setTcpPort(tcp);
            properties.setWebsocketPort(ws);
            properties.setBusinessThreads(16);
            properties.setBusinessQueueCapacity(8192);
            // One host runs every harness connection; per-IP login limits would throttle the
            // whole run instead of exercising lifecycle behaviour.
            properties.setLoginLimitPerWindow(100_000);
            // 200 conns × 5 msg/s = one msg every 200ms per connection; allow a burst of 50/s.
            properties.setChatLimitPerWindow(50);
            properties.setHeartbeatLimitPerWindow(20);
            properties.setReaderIdleSeconds(120);
            return properties;
        });
        context.registerBean(GameRateLimiter.class);
        context.registerBean(GameBusinessExecutor.class);
        context.registerBean(GameMetrics.class);
        context.registerBean(MessageRegistry.class);
        context.registerBean(MessageDispatcher.class);
        context.registerBean(GameServerHandler.class);
        context.registerBean(TcpChannelInitializer.class);
        context.registerBean(WebSocketChannelInitializer.class);
        context.registerBean(NettyServerLifecycle.class);
        context.registerBean(HarnessHandlers.class, () -> new HarnessHandlers(
                context.getBean(SessionManager.class), bindCompletedNanos));
        context.refresh();

        NettyServerProperties properties = context.getBean(NettyServerProperties.class);
        sessionManager = context.getBean(SessionManager.class);
        lifecycle = context.getBean(NettyServerLifecycle.class);
        if (!lifecycle.isRunning()) {
            lifecycle.start();
        }
        tcpPort = properties.getTcpPort();
    }

    @AfterEach
    void stopServer() {
        if (lifecycle != null && lifecycle.isRunning()) {
            lifecycle.stop();
        }
        if (context != null) {
            context.close();
        }
    }

    @Test
    void takeoverNotifiesOldConnectionFirstThenDisconnectsIt() throws Exception {
        long playerId = newPlayer();
        try (RawGameClient old = newClient(playerId);
             RawGameClient fresh = newClient(playerId)) {
            old.login(tokenFor(playerId));
            assertEquals(0, old.awaitLogin(5000));

            fresh.login(tokenFor(playerId));
            assertEquals(0, fresh.awaitLogin(5000));

            assertTrue(old.awaitClosed(5000), "old connection must be closed after being replaced");
            SystemNotify replaced = lastNotice(old);
            assertNotNull(replaced);
            assertEquals(ErrorCode.REPLACED.code(), replaced.getCode());
            assertEquals(NotifyReason.REPLACED, replaced.getReason());
            assertEquals(1, sessionManager.onlineCount());
            assertTrue(sessionManager.isOwner(playerId, freshChannel(playerId)));
        }
    }

    @Test
    void newConnectionCanChatAsSoonAsLoginResponseArrives() throws Exception {
        long sender = newPlayer();
        long observer = newPlayer();
        try (RawGameClient fresh = newClient(sender);
             RawGameClient watcher = newClient(observer)) {
            watcher.login(tokenFor(observer));
            assertEquals(0, watcher.awaitLogin(5000));
            fresh.login(tokenFor(sender));
            assertEquals(0, fresh.awaitLogin(5000));

            long before = watcher.chatReceived.get();
            fresh.sendChat("chat-right-after-login");
            assertTrue(awaitChatDelta(watcher, before, 5000),
                    "a connection must be able to chat immediately after its login success");
        }
    }

    @Test
    void chatFromReplacedConnectionNeverReachesBroadcast() throws Exception {
        long sender = newPlayer();
        long observer = newPlayer();
        try (RawGameClient old = newClient(sender);
             RawGameClient fresh = newClient(sender);
             RawGameClient watcher = newClient(observer)) {
            watcher.login(tokenFor(observer));
            assertEquals(0, watcher.awaitLogin(5000));
            old.login(tokenFor(sender));
            assertEquals(0, old.awaitLogin(5000));
            fresh.login(tokenFor(sender));
            assertEquals(0, fresh.awaitLogin(5000));
            assertTrue(old.awaitClosed(5000));

            long before = watcher.chatReceived.get();
            try {
                old.sendChat("stale-after-takeover");
            } catch (IOException expected) {
                // the socket may already be closed; either outcome is acceptable
            }
            Thread.sleep(400);
            assertEquals(before, watcher.chatReceived.get(),
                    "chat from a replaced connection must never enter the broadcast");
        }
    }

    @Test
    void kickRemovesFromOnlineSilencesBroadcastAndIsIdempotent() throws Exception {
        long playerId = newPlayer();
        try (RawGameClient victim = newClient(playerId)) {
            victim.login(tokenFor(playerId));
            assertEquals(0, victim.awaitLogin(5000));
            assertEquals(1, sessionManager.onlineCount());

            assertTrue(sessionManager.kick(playerId));
            assertTrue(victim.awaitClosed(5000));
            assertEquals(ErrorCode.KICKED.code(), lastNotice(victim).getCode());
            assertEquals(0, sessionManager.onlineCount());

            int chatsBefore = (int) victim.chatReceived.get();
            sessionManager.broadcast(new GamePacket(MsgIds.CHAT_MSG,
                    ChatMessage.newBuilder().setNickname("system").setContent("after-kick").build().toByteArray()));
            Thread.sleep(200);
            assertEquals(chatsBefore, (int) victim.chatReceived.get(),
                    "a kicked player must not receive broadcasts");

            assertFalse(sessionManager.kick(playerId), "a repeated kick must report offline");
        }
    }

    @Test
    void abnormalDisconnectAndAnonymousConnectionBothLeaveOnlineConsistent() throws Exception {
        long playerId = newPlayer();
        RawGameClient client = newClient(playerId);
        client.login(tokenFor(playerId));
        assertEquals(0, client.awaitLogin(5000));
        assertEquals(1, sessionManager.onlineCount());
        client.close();
        assertEventually(0, sessionManager::onlineCount, "abrupt close must clear the online view");

        RawGameClient anonymous = newClient(newPlayer());
        anonymous.sendChat("unlogged");
        Thread.sleep(150);
        assertEquals(0, sessionManager.onlineCount());
        // An unauthenticated connection must never receive a broadcast either.
        int chats = (int) anonymous.chatReceived.get();
        sessionManager.broadcast(new GamePacket(MsgIds.CHAT_MSG,
                ChatMessage.newBuilder().setNickname("system").setContent("anon-check").build().toByteArray()));
        Thread.sleep(150);
        assertEquals(chats, (int) anonymous.chatReceived.get());
        anonymous.close();
    }

    @Test
    void concurrentLoginsForSameAccountLeaveExactlyOneBinding() throws Exception {
        for (int round = 0; round < 8; round++) {
            long playerId = newPlayer();
            int connections = 12;
            ExecutorService pool = Executors.newFixedThreadPool(connections);
            CountDownLatch start = new CountDownLatch(1);
            List<RawGameClient> clients = new ArrayList<>();
            AtomicReference<Throwable> failure = new AtomicReference<>();
            for (int i = 0; i < connections; i++) {
                RawGameClient client = newClient(playerId);
                clients.add(client);
                pool.execute(() -> {
                    try {
                        start.await();
                        client.login(tokenFor(playerId));
                        // A connection superseded before its own login response could be
                        // closed first; only a client that is still open must see success.
                        int code = client.awaitLogin(5000);
                        if (code != 0 && !client.isClosed()) {
                            throw new IllegalStateException("login failed code=" + code);
                        }
                    } catch (Throwable e) {
                        failure.compareAndSet(null, e);
                    }
                });
            }
            start.countDown();
            pool.shutdown();
            assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS));
            if (failure.get() != null) {
                throw new AssertionError("concurrent login failed", failure.get());
            }

            Thread.sleep(300);
            assertEquals(1, sessionManager.onlineCount(), "one live binding per account");
            assertEquals(1, sessionManager.activeSessions().size(), "no double counting");
            for (RawGameClient client : clients) {
                client.close();
            }
            assertEventually(0, sessionManager::onlineCount, "closing all must return to zero");
        }
    }

    @Test
    void shutdownClosesConnectionsAndResetsOnlineWithinTenSeconds() throws Exception {
        List<RawGameClient> clients = new ArrayList<>();
        for (int i = 0; i < 50; i++) {
            long playerId = newPlayer();
            RawGameClient client = newClient(playerId);
            clients.add(client);
            client.login(tokenFor(playerId));
            assertEquals(0, client.awaitLogin(5000));
        }
        assertEquals(50, sessionManager.onlineCount());

        long start = System.nanoTime();
        lifecycle.stop();
        long elapsed = System.nanoTime() - start;
        assertTrue(elapsed <= TimeUnit.SECONDS.toNanos(10),
                "shutdown took " + millis(elapsed) + "ms, budget 10s");
        assertEquals(0, sessionManager.onlineCount());
        for (RawGameClient client : clients) {
            assertTrue(client.awaitClosed(2000), "all connections must be closed on shutdown");
        }
    }

    @Test
    @EnabledIfSystemProperty(named = "runPerfHarness", matches = "true")
    void loginVisibilityAndBroadcastLatencyStayWithinBudget() throws Exception {
        int connections = 200;
        int messagesPerSecond = 5;
        int seconds = 3;

        List<RawGameClient> clients = new ArrayList<>();
        List<Long> ids = new ArrayList<>();
        for (int i = 0; i < connections; i++) {
            long playerId = newPlayer();
            ids.add(playerId);
            clients.add(newClient(playerId));
        }

        // Warm the JIT/pipeline so the percentiles describe steady-state behaviour rather
        // than class loading and first-pass compilation of the very first batch.
        warmUp(20, TimeUnit.MILLISECONDS.toNanos(20));

        ConcurrentLinkedQueue<Long> loginVisibility = new ConcurrentLinkedQueue<>();
        ExecutorService pool = Executors.newFixedThreadPool(32);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        for (int i = 0; i < connections; i++) {
            RawGameClient client = clients.get(i);
            long playerId = ids.get(i);
            pool.execute(() -> {
                try {
                    long sent = System.nanoTime();
                    client.login(tokenFor(playerId));
                    if (client.awaitLogin(10_000) != 0) {
                        throw new IllegalStateException("login failed playerId=" + playerId);
                    }
                    // Server-side visibility: the instant bind() completed and the player
                    // became part of the online view. Polling from 200 busy client threads
                    // would measure scheduler noise rather than the server's own latency.
                    Long bound = bindCompletedNanos.get(playerId);
                    while (bound == null) {
                        Thread.sleep(1);
                        bound = bindCompletedNanos.get(playerId);
                    }
                    loginVisibility.add(bound - sent);
                } catch (Throwable e) {
                    failure.compareAndSet(null, e);
                }
            });
        }
        pool.shutdown();
        assertTrue(pool.awaitTermination(20, TimeUnit.SECONDS));
        if (failure.get() != null) {
            throw new AssertionError("login sweep failed", failure.get());
        }
        assertEquals(connections, sessionManager.onlineCount());
        assertEquals(connections, loginVisibility.size(), "every login must become visible");
        long loginP95 = percentile(new ArrayList<>(loginVisibility), 95);
        assertTrue(loginP95 <= TimeUnit.MILLISECONDS.toNanos(150),
                "login→online-view p95 was " + millis(loginP95) + "ms, budget 150ms");

        ExecutorService senders = Executors.newFixedThreadPool(connections);
        int rounds = messagesPerSecond * seconds;
        for (RawGameClient client : clients) {
            String tag = client.nickname();
            senders.execute(() -> {
                try {
                    for (int r = 0; r < rounds; r++) {
                        client.sendChat(tag);
                        Thread.sleep(1000L / messagesPerSecond);
                    }
                } catch (IOException e) {
                    failure.compareAndSet(null, e);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
        }
        senders.shutdown();
        assertTrue(senders.awaitTermination(30, TimeUnit.SECONDS));
        Thread.sleep(2000);
        if (failure.get() != null) {
            throw new AssertionError("broadcast sweep failed", failure.get());
        }

        List<Long> latencies = new ArrayList<>();
        long received = 0;
        for (RawGameClient client : clients) {
            for (Long latency : client.ownLatenciesNanos) {
                latencies.add(latency);
            }
            received += client.chatReceived.get();
        }
        // Every broadcast fans out to all 200 connections: total deliveries are
        // connections * rounds * connections.
        long expected = (long) connections * rounds * connections;
        assertTrue(received >= expected * 0.95,
                "broadcast delivered " + received + "/" + expected + " frames");
        long p50 = percentile(latencies, 50);
        long p95 = percentile(latencies, 95);
        long p99 = percentile(latencies, 99);
        System.out.printf("HARNESS broadcast frames=%d/%d samples=%d p50=%dms p95=%dms p99=%dms max=%dms loginP95=%dms%n",
                received, expected, latencies.size(), millis(p50), millis(p95), millis(p99),
                millis(Collections.max(latencies)), millis(loginP95));
        assertTrue(p95 <= TimeUnit.MILLISECONDS.toNanos(200),
                "broadcast p95 was " + millis(p95) + "ms, budget 200ms");
        assertTrue(p99 <= TimeUnit.MILLISECONDS.toNanos(500),
                "broadcast p99 was " + millis(p99) + "ms, budget 500ms");

        for (RawGameClient client : clients) {
            client.close();
        }
        assertEventually(0, sessionManager::onlineCount, "all connections closed");
    }

    private void warmUp(int connections, long targetNanos) throws InterruptedException, IOException {
        ExecutorService pool = Executors.newFixedThreadPool(connections);
        List<RawGameClient> clients = new ArrayList<>();
        for (int i = 0; i < connections; i++) {
            long playerId = newPlayer();
            RawGameClient client = newClient(playerId);
            clients.add(client);
            long sent = System.nanoTime();
            pool.execute(() -> {
                try {
                    client.login(tokenFor(playerId));
                    client.awaitLogin(5000);
                    while (System.nanoTime() < sent + targetNanos) {
                        Thread.onSpinWait();
                    }
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            });
        }
        pool.shutdown();
        assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS));
        for (RawGameClient client : clients) {
            client.close();
        }
        assertEventually(0, sessionManager::onlineCount, "warm-up clients closed");
    }

    private RawGameClient newClient(long playerId) throws IOException {
        return new RawGameClient("127.0.0.1", tcpPort, nick(playerId));
    }

    private String nick(long playerId) {
        return nicknames.get(playerId);
    }

    private String tokenFor(long playerId) {
        return TOKEN_PREFIX + nicknames.get(playerId);
    }

    private long newPlayer() {
        long id = ids.incrementAndGet();
        nicknames.put(id, NICK_PREFIX + id);
        return id;
    }

    private Channel freshChannel(long playerId) {
        return sessionManager.get(playerId).map(s -> s.getChannel()).orElse(null);
    }

    private static SystemNotify lastNotice(RawGameClient client) {
        List<SystemNotify> notices = client.notices();
        return notices.isEmpty() ? null : notices.get(notices.size() - 1);
    }

    private static boolean awaitChatDelta(RawGameClient client, long before, long timeoutMs)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        while (System.nanoTime() < deadline) {
            if (client.chatReceived.get() > before) {
                return true;
            }
            Thread.sleep(10);
        }
        return false;
    }

    private static long percentile(List<Long> samples, int pct) {
        if (samples.isEmpty()) {
            return Long.MAX_VALUE;
        }
        List<Long> sorted = new ArrayList<>(samples);
        Collections.sort(sorted);
        int index = (int) Math.ceil(sorted.size() * pct / 100.0) - 1;
        return sorted.get(Math.max(0, Math.min(sorted.size() - 1, index)));
    }

    private static long millis(long nanos) {
        return TimeUnit.NANOSECONDS.toMillis(nanos);
    }

    private static void assertEventually(int expected, java.util.function.IntSupplier supplier, String message)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < deadline) {
            if (supplier.getAsInt() == expected) {
                return;
            }
            Thread.sleep(20);
        }
        assertEquals(expected, supplier.getAsInt(), message);
    }

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            socket.setReuseAddress(true);
            return socket.getLocalPort();
        }
    }

    /** Minimal handler set sharing the production dispatcher/session machinery. */
    @GameMessageController
    static class HarnessHandlers {

        private final SessionManager sessionManager;
        private final Map<Long, Long> bindCompletedNanos;

        HarnessHandlers(SessionManager sessionManager, Map<Long, Long> bindCompletedNanos) {
            this.sessionManager = sessionManager;
            this.bindCompletedNanos = bindCompletedNanos;
        }

        @GameHandler(msgId = MsgIds.LOGIN_REQ)
        public GamePacket login(ChannelHandlerContext ctx, LoginRequest request) {
            String token = request.getToken();
            if (!token.startsWith(TOKEN_PREFIX)) {
                return new GamePacket(MsgIds.LOGIN_RESP, LoginResponse.newBuilder()
                        .setCode(ErrorCode.INVALID_TOKEN.code()).setMessage("invalid token").build().toByteArray());
            }
            String nickname = token.substring(TOKEN_PREFIX.length());
            long playerId = Long.parseLong(nickname.substring(NICK_PREFIX.length()));
            sessionManager.bind(playerId, nickname, ctx.channel());
            bindCompletedNanos.put(playerId, System.nanoTime());
            return new GamePacket(MsgIds.LOGIN_RESP, LoginResponse.newBuilder()
                    .setCode(ErrorCode.OK.code()).setMessage("login ok")
                    .setPlayerId(playerId).setNickname(nickname).build().toByteArray());
        }

        @GameHandler(msgId = MsgIds.CHAT_REQ)
        public GamePacket chat(ChannelHandlerContext ctx, ChatRequest request) {
            Long playerId = ctx.channel().attr(SessionManager.PLAYER_ID).get();
            String nickname = ctx.channel().attr(SessionManager.NICKNAME).get();
            if (playerId == null) {
                return null;
            }
            ChatMessage message = ChatMessage.newBuilder()
                    .setPlayerId(playerId)
                    .setNickname(nickname)
                    .setContent(request.getContent())
                    .setTimestamp(System.currentTimeMillis())
                    .build();
            sessionManager.broadcastFromPlayer(playerId, ctx.channel(),
                    new GamePacket(MsgIds.CHAT_MSG, message.toByteArray()));
            return null;
        }

        @GameHandler(msgId = MsgIds.HEARTBEAT_REQ)
        public GamePacket heartbeat(ChannelHandlerContext ctx, HeartbeatRequest request) {
            return new GamePacket(MsgIds.HEARTBEAT_RESP, HeartbeatResponse.newBuilder()
                    .setServerTime(System.currentTimeMillis()).build().toByteArray());
        }
    }
}
