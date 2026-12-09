package com.cheng.game.network.limit;

import com.cheng.game.common.protocol.MsgIds;
import com.cheng.game.network.config.NettyServerProperties;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import jakarta.annotation.PreDestroy;
import org.springframework.stereotype.Component;

import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Per-connection rate limiting.
 *
 * <p>Chat and heartbeat limits are keyed by channel, not by client IP: many players can
 * legitimately share one NAT address, and a per-IP bucket would throttle the whole server
 * as soon as a load-test or a lobby opens hundreds of connections from one host. Login
 * (pre-authentication) is the only op still limited per IP, to blunt credential stuffing.
 */
@Component
public class GameRateLimiter {

    private final NettyServerProperties properties;
    private final WindowRateLimiter limiter = new WindowRateLimiter();
    private final ScheduledExecutorService cleaner = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread thread = new Thread(r, "game-rate-limit-cleaner");
        thread.setDaemon(true);
        return thread;
    });

    public GameRateLimiter(NettyServerProperties properties) {
        this.properties = properties;
        this.cleaner.scheduleAtFixedRate(() -> limiter.evictExpired(TimeUnit.MINUTES.toMillis(5)),
                1, 1, TimeUnit.MINUTES);
    }

    public boolean allow(ChannelHandlerContext ctx, short msgId) {
        String channelId = ctx.channel().id().asShortText();
        return switch (msgId) {
            case MsgIds.HEARTBEAT_REQ -> allowKey("hb:ch:" + channelId,
                    properties.getHeartbeatLimitPerWindow(), window());
            case MsgIds.CHAT_REQ -> allowKey("chat:ch:" + channelId,
                    properties.getChatLimitPerWindow(), window());
            case MsgIds.LOGIN_REQ -> allowKey("login:ip:" + clientIp(ctx),
                    properties.getLoginLimitPerWindow(), seconds(properties.getLoginWindowSeconds()));
            default -> true;
        };
    }

    private long window() {
        return seconds(properties.getRateLimitWindowSeconds());
    }

    private boolean allowKey(String key, int limit, long windowMs) {
        return limiter.tryAcquire(key, limit, windowMs);
    }

    /** Drops a closed connection's buckets so a long-lived process does not accrue keys. */
    public void forget(Channel channel) {
        String channelId = channel.id().asShortText();
        limiter.forget("hb:ch:" + channelId);
        limiter.forget("chat:ch:" + channelId);
    }

    private static long seconds(int value) {
        return TimeUnit.SECONDS.toMillis(Math.max(1, value));
    }

    public static String clientIp(ChannelHandlerContext ctx) {
        SocketAddress address = ctx.channel().remoteAddress();
        if (address instanceof InetSocketAddress inet) {
            return inet.getAddress().getHostAddress();
        }
        return "unknown";
    }

    @PreDestroy
    public void shutdown() {
        cleaner.shutdownNow();
    }
}
