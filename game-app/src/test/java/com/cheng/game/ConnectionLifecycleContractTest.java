package com.cheng.game;

import com.cheng.game.app.security.JwtService;
import com.cheng.game.common.error.ErrorCode;
import com.cheng.game.network.config.NettyServerProperties;
import com.cheng.game.network.server.NettyServerLifecycle;
import com.cheng.game.network.session.SessionManager;
import com.cheng.game.persistence.mapper.UserMapper;
import com.cheng.game.protocol.NotifyReason;
import com.cheng.game.protocol.SystemNotify;
import com.cheng.game.support.FreePorts;
import com.cheng.game.support.TcpGameClient;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.data.redis.core.SetOperations;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.util.Set;
import java.util.function.Supplier;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.when;

/**
 * Full-stack lifecycle contract test: real Spring context, real Netty server, real JWT tokens,
 * real X-Ops-Token filter. MySQL and Redis are replaced by a mocked mapper and an in-memory
 * set, so this runs anywhere (including hosts without Docker). Token issuance through the
 * HTTP endpoints is covered by {@link GameServerE2ETest} in CI.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class ConnectionLifecycleContractTest {

    private static final int TCP_PORT = FreePorts.next();
    private static final int WS_PORT = FreePorts.next();
    private static final String OPS_TOKEN = "contract-ops-token";
    private static final long PLAYER_A = 101L;

    private static final Map<String, Set<String>> REDIS_SETS = new ConcurrentHashMap<>();

    @MockitoBean
    UserMapper userMapper;

    @MockitoBean
    StringRedisTemplate redisTemplate;

    @DynamicPropertySource
    static void registerProperties(DynamicPropertyRegistry registry) {
        registry.add("game.netty.tcp-port", () -> TCP_PORT);
        registry.add("game.netty.websocket-port", () -> WS_PORT);
        registry.add("game.security.jwt-secret", () -> "contract-test-secret-key-at-least-32-bytes-long!!");
        registry.add("game.security.ops-token", () -> OPS_TOKEN);
        registry.add("spring.flyway.enabled", () -> false);
        // Point at an unreachable database to prove the suite does not depend on a live MySQL:
        // every mapper call is mocked, so the datasource must never be opened.
        registry.add("spring.datasource.url", () -> "jdbc:mysql://127.0.0.1:1/game?connectTimeout=500");
        registry.add("spring.datasource.hikari.initialization-fail-timeout", () -> -1);
        // The contract suite logs many players in from one host; IP-based login limiting would
        // otherwise reject the suite itself instead of exercising the lifecycle.
        registry.add("game.netty.login-limit-per-window", () -> 100_000);
    }

    @LocalServerPort
    int httpPort;

    @Autowired
    TestRestTemplate restTemplate;

    @Autowired
    ObjectMapper objectMapper;

    @Autowired
    SessionManager sessionManager;

    @Autowired
    NettyServerProperties nettyProperties;

    @Autowired
    JwtService jwtService;

    @Autowired
    NettyServerLifecycle lifecycle;

    @Autowired
    void wireRedis() {
        @SuppressWarnings("unchecked")
        SetOperations<String, String> setOps = org.mockito.Mockito.mock(SetOperations.class);
        // SetOperations.add/remove are varargs: values arrive as separate raw arguments.
        lenient().when(setOps.add(anyString(), any(String[].class))).thenAnswer(invocation -> {
            Set<String> set = REDIS_SETS.computeIfAbsent(
                    (String) invocation.getArgument(0), ignored -> ConcurrentHashMap.newKeySet());
            long added = 0;
            Object[] args = invocation.getArguments();
            for (int i = 1; i < args.length; i++) {
                if (set.add(String.valueOf(args[i]))) {
                    added++;
                }
            }
            return added;
        });
        lenient().when(setOps.remove(anyString(), any(Object[].class))).thenAnswer(invocation -> {
            Set<String> set = REDIS_SETS.get((String) invocation.getArgument(0));
            long removed = 0;
            Object[] args = invocation.getArguments();
            if (set != null) {
                for (int i = 1; i < args.length; i++) {
                    if (set.remove(String.valueOf(args[i]))) {
                        removed++;
                    }
                }
            }
            return removed;
        });
        lenient().when(setOps.size(anyString())).thenAnswer(invocation ->
                (long) REDIS_SETS.getOrDefault((String) invocation.getArgument(0), Set.of()).size());
        lenient().when(redisTemplate.opsForSet()).thenReturn(setOps);
        lenient().when(redisTemplate.expire(anyString(), any())).thenReturn(Boolean.TRUE);
        lenient().when(redisTemplate.delete(anyString())).thenAnswer(invocation -> {
            REDIS_SETS.remove((String) invocation.getArgument(0));
            return Boolean.TRUE;
        });
        lenient().when(userMapper.selectById(any())).thenReturn(null);
        lenient().when(userMapper.selectOne(any())).thenReturn(null);
    }

    @Test
    void takeoverNotifiesOldConnectionBeforeClosingAndKeepsOneBinding() throws Exception {
        String token = tokenFor(PLAYER_A);
        try (TcpGameClient old = client();
             TcpGameClient fresh = client()) {
            assertEquals(0, old.login(token).getCode());
            assertOnlineViewCount(1);

            assertEquals(0, fresh.login(token).getCode());

            SystemNotify replaced = old.readNotify(5000);
            assertNotNull(replaced, "old connection must be told it was replaced");
            assertEquals(ErrorCode.REPLACED.code(), replaced.getCode());
            assertEquals(NotifyReason.REPLACED, replaced.getReason());
            assertTrue(old.isClosed(2000), "old connection must be closed after the notice");

            assertOnlineViewCount(1);
            // The new connection can chat immediately after its own login success.
            fresh.sendChat("fresh-after-takeover");
            assertTrue(fresh.readChat(5000).contains("fresh-after-takeover"));
            assertOnlineViewCount(1);
        }
        waitForOnline(0);
    }

    @Test
    void kickIsVisibleImmediatelyAndRepeatedKickReportsOffline() throws Exception {
        String token = tokenFor(PLAYER_A);
        try (TcpGameClient victim = client()) {
            assertEquals(0, victim.login(token).getCode());
            assertOnlineViewCount(1);

            JsonNode kick = ops(HttpMethod.POST, "/api/ops/kick/" + PLAYER_A, Map.of());
            assertEquals(0, kick.path("code").asInt(), kick.toString());
            SystemNotify kicked = victim.readNotify(5000);
            assertEquals(ErrorCode.KICKED.code(), kicked.getCode());
            assertTrue(victim.isClosed(2000));
            assertOnlineViewCount(0);

            // A repeated kick is an explicit business result, not an HTTP error.
            ResponseEntity<String> repeat = rawOps(HttpMethod.POST, "/api/ops/kick/" + PLAYER_A, Map.of());
            assertEquals(200, repeat.getStatusCode().value());
            JsonNode repeatBody = objectMapper.readTree(repeat.getBody());
            assertEquals(ErrorCode.PLAYER_OFFLINE.code(), repeatBody.path("code").asInt());
        }
    }

    @Test
    void anonymousAndDisconnectedConnectionsAreNotOnline() throws Exception {
        try (TcpGameClient anonymous = client()) {
            anonymous.sendChat("unlogged");
            assertEquals(0, sessionManager.onlineCount());
            assertOnlineViewCount(0);
        }

        String token = tokenFor(PLAYER_A);
        try (TcpGameClient bound = client()) {
            assertEquals(0, bound.login(token).getCode());
            assertOnlineViewCount(1);
            bound.close();
            waitForOnline(0);
            assertOnlineViewCount(0);
        }
    }

    @Test
    void loginAndKickInterleavedLeaveConsistentView() throws Exception {
        String token = tokenFor(PLAYER_A);
        for (int round = 0; round < 5; round++) {
            try (TcpGameClient first = client(); TcpGameClient second = client()) {
                assertEquals(0, first.login(token).getCode());
                assertEquals(0, second.login(token).getCode());
                waitForOnline(1);
                ops(HttpMethod.POST, "/api/ops/kick/" + PLAYER_A, Map.of());
                waitForOnline(0);
                second.close();
                first.close();
                waitForOnline(0);
                assertOnlineViewCount(0);
            }
        }
    }

    @Test
    void sharedOnlineProjectionFollowsLoginKickAndDisconnect() throws Exception {
        String token = tokenFor(PLAYER_A);

        try (TcpGameClient client = client()) {
            assertEquals(0, client.login(token).getCode());
            awaitSharedCount(1, "login must add the player to the shared online set");

            ops(HttpMethod.POST, "/api/ops/kick/" + PLAYER_A, Map.of());
            awaitSharedCount(0, "kick must remove the player from the shared online set");
        }

        try (TcpGameClient client = client()) {
            assertEquals(0, client.login(token).getCode());
            awaitSharedCount(1, "re-login must add the player back");
        }
        awaitSharedCount(0, "client disconnect must remove the player");
    }

    @Test
    void restartClosesEverythingAndCountsOnlineFromZero() throws Exception {
        String token = tokenFor(PLAYER_A);
        TcpGameClient client = client();
        assertEquals(0, client.login(token).getCode());
        waitForOnline(1);
        awaitSharedCount(1, "player must be online before the restart");

        long start = System.nanoTime();
        lifecycle.stop();
        long stopMillis = (System.nanoTime() - start) / 1_000_000;
        assertTrue(stopMillis <= 10_000, "shutdown took " + stopMillis + "ms, budget 10s");
        assertTrue(client.isClosed(2000), "connections must be closed on shutdown");
        assertEquals(0, sessionManager.onlineCount());
        assertEquals(0, sessionManager.activeSessions().size());
        awaitSharedCount(0, "shutdown must clear the shared online set");

        lifecycle.start();
        assertEquals(0, sessionManager.onlineCount(), "a restarted server starts at zero");
        awaitSharedCount(0, "restart must not resurrect stale online entries");

        try (TcpGameClient afterRestart = client()) {
            assertEquals(0, afterRestart.login(token).getCode());
            waitForOnline(1);
            awaitSharedCount(1, "logins after restart count again");
        }
        waitForOnline(0);
        client.close();
    }

    @Test
    void opsEndpointsStillRequireTheOpsToken() throws Exception {
        ResponseEntity<String> missing = restTemplate.getForEntity(
                "http://localhost:" + httpPort + "/api/ops/online", String.class);
        assertEquals(403, missing.getStatusCode().value());

        HttpHeaders headers = new HttpHeaders();
        headers.set("X-Ops-Token", "wrong");
        ResponseEntity<String> wrong = restTemplate.exchange(
                "http://localhost:" + httpPort + "/api/ops/online", HttpMethod.GET,
                new HttpEntity<>(headers), String.class);
        assertEquals(403, wrong.getStatusCode().value());
    }

    private String tokenFor(long playerId) {
        return jwtService.createToken(playerId, "alpha", "Nick-alpha");
    }

    private TcpGameClient client() throws Exception {
        return new TcpGameClient("127.0.0.1", nettyProperties.getTcpPort());
    }

    private void assertOnlineViewCount(int expected) throws Exception {
        JsonNode online = ops(HttpMethod.GET, "/api/ops/online", null);
        assertEquals(0, online.path("code").asInt(), online.toString());
        JsonNode data = online.path("data");
        assertEquals(expected, data.path("sessionCount").asInt(), online.toString());
        assertEquals(expected, data.path("players").size(), online.toString());
    }

    private void awaitSharedCount(int expected, String message) throws Exception {
        awaitValue(() -> (int) REDIS_SETS.getOrDefault("game:online:players", Set.of()).size(),
                expected, message);
    }

    private static void awaitValue(Supplier<Integer> supplier, int expected, String message)
            throws InterruptedException {
        long deadline = System.nanoTime() + 3_000_000_000L;
        while (System.nanoTime() < deadline) {
            if (supplier.get() == expected) {
                return;
            }
            Thread.sleep(20);
        }
        assertEquals(expected, supplier.get(), message);
    }

    private void waitForOnline(int expected) throws Exception {
        long deadline = System.nanoTime() + 3_000_000_000L;
        while (System.nanoTime() < deadline && sessionManager.onlineCount() != expected) {
            Thread.sleep(20);
        }
        assertEquals(expected, sessionManager.onlineCount());
    }

    private JsonNode ops(HttpMethod method, String path, Map<String, Object> body) throws Exception {
        return objectMapper.readTree(rawOps(method, path, body).getBody());
    }

    private ResponseEntity<String> rawOps(HttpMethod method, String path, Map<String, Object> body) {
        HttpHeaders headers = new HttpHeaders();
        headers.set("X-Ops-Token", OPS_TOKEN);
        headers.setContentType(MediaType.APPLICATION_JSON);
        return restTemplate.exchange(
                "http://localhost:" + httpPort + path, method, new HttpEntity<>(body, headers), String.class);
    }
}
