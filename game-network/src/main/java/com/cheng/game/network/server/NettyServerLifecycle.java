package com.cheng.game.network.server;

import com.cheng.game.network.config.NettyServerProperties;
import com.cheng.game.network.session.OnlineStateResetEvent;
import com.cheng.game.network.session.SessionManager;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.util.concurrent.Future;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;

@Component
public class NettyServerLifecycle implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(NettyServerLifecycle.class);

    /** Total shutdown budget for closing connections, groups and clearing the online view. */
    private static final long SHUTDOWN_BUDGET_SECONDS = 10;

    private final NettyServerProperties properties;
    private final TcpChannelInitializer tcpChannelInitializer;
    private final WebSocketChannelInitializer webSocketChannelInitializer;
    private final SessionManager sessionManager;
    private final ApplicationEventPublisher eventPublisher;

    private volatile boolean running;
    private EventLoopGroup bossGroup;
    private EventLoopGroup workerGroup;
    private Channel tcpChannel;
    private Channel wsChannel;

    public NettyServerLifecycle(NettyServerProperties properties,
                                TcpChannelInitializer tcpChannelInitializer,
                                WebSocketChannelInitializer webSocketChannelInitializer,
                                SessionManager sessionManager,
                                ApplicationEventPublisher eventPublisher) {
        this.properties = properties;
        this.tcpChannelInitializer = tcpChannelInitializer;
        this.webSocketChannelInitializer = webSocketChannelInitializer;
        this.sessionManager = sessionManager;
        this.eventPublisher = eventPublisher;
    }

    @Override
    public void start() {
        if (!properties.isEnabled() || running) {
            return;
        }
        int workers = properties.getWorkerThreads() > 0
                ? properties.getWorkerThreads()
                : Math.max(4, Runtime.getRuntime().availableProcessors() * 2);
        bossGroup = new NioEventLoopGroup(properties.getBossThreads());
        workerGroup = new NioEventLoopGroup(workers);
        try {
            // Reset before the listening sockets open: any login that arrives afterwards is
            // ordered after the reset, so a restart always starts counting from zero.
            eventPublisher.publishEvent(OnlineStateResetEvent.INSTANCE);
            ServerBootstrap tcpBootstrap = new ServerBootstrap()
                    .group(bossGroup, workerGroup)
                    .channel(NioServerSocketChannel.class)
                    .childOption(ChannelOption.SO_KEEPALIVE, true)
                    .childOption(ChannelOption.TCP_NODELAY, true)
                    .childHandler(tcpChannelInitializer);
            tcpChannel = tcpBootstrap.bind(properties.getTcpPort()).sync().channel();
            log.info("Netty TCP game server started on port {}", properties.getTcpPort());

            ServerBootstrap wsBootstrap = new ServerBootstrap()
                    .group(bossGroup, workerGroup)
                    .channel(NioServerSocketChannel.class)
                    .childHandler(webSocketChannelInitializer);
            wsChannel = wsBootstrap.bind(properties.getWebsocketPort()).sync().channel();
            log.info("Netty WebSocket game server started on port {} path {}",
                    properties.getWebsocketPort(), properties.getWebsocketPath());
            running = true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Failed to start Netty servers", e);
        } catch (Exception e) {
            stop();
            throw new IllegalStateException("Failed to start Netty servers", e);
        }
    }

    @Override
    public void stop() {
        if (!running && bossGroup == null) {
            return;
        }
        running = false;
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(SHUTDOWN_BUDGET_SECONDS);
        closeQuietly(tcpChannel);
        closeQuietly(wsChannel);

        // Close every player connection and clear the in-memory online set first, then
        // clear the shared online view, so a restart begins from zero rather than from
        // stale entries of a process that died.
        sessionManager.closeAll();
        try {
            eventPublisher.publishEvent(OnlineStateResetEvent.INSTANCE);
        } catch (RuntimeException e) {
            log.warn("Failed to reset online view during shutdown", e);
        }

        shutdownGroup(bossGroup, deadline);
        shutdownGroup(workerGroup, deadline);
        bossGroup = null;
        workerGroup = null;
        log.info("Netty game servers stopped");
    }

    /** Non-blocking-but-bounded shadow of {@code shutdownGracefully}: never exceeds the budget. */
    private void shutdownGroup(EventLoopGroup group, long deadline) {
        if (group == null) {
            return;
        }
        Future<?> future = group.shutdownGracefully(0, remainingMillis(deadline), TimeUnit.MILLISECONDS);
        future.awaitUninterruptibly(remainingMillis(deadline));
        log.info("Event loop group shuttered: {}", group);
    }

    private static long remainingMillis(long deadline) {
        return Math.max(1, TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime()));
    }

    private void closeQuietly(Channel channel) {
        if (channel != null) {
            try {
                channel.close().syncUninterruptibly();
            } catch (Exception ignored) {
                // ignore
            }
        }
    }

    public boolean isTcpBound() {
        return tcpChannel != null && tcpChannel.isActive();
    }

    public boolean isWebsocketBound() {
        return wsChannel != null && wsChannel.isActive();
    }

    public int tcpPort() {
        return properties.getTcpPort();
    }

    public int websocketPort() {
        return properties.getWebsocketPort();
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public int getPhase() {
        return Integer.MAX_VALUE - 100;
    }
}
