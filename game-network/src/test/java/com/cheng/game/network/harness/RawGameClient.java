package com.cheng.game.network.harness;

import com.cheng.game.common.protocol.MsgIds;
import com.cheng.game.protocol.ChatMessage;
import com.cheng.game.protocol.LoginResponse;
import com.cheng.game.protocol.SystemNotify;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Blocking TCP client used by the local multi-connection harness. Runs a reader thread that
 * classifies frames: login responses, system notices, EOF, and chat messages. Chat frames are
 * checked against this client's own {@link #tag} so the sender can measure how long its own
 * broadcast took to come back around.
 */
final class RawGameClient implements AutoCloseable {

    private final Socket socket;
    private final DataOutputStream out;
    private final DataInputStream in;
    private final String tag;

    private final CountDownLatch loginDone = new CountDownLatch(1);
    private final CountDownLatch closedLatch = new CountDownLatch(1);
    private final List<SystemNotify> notices = new CopyOnWriteArrayList<>();
    private final AtomicBoolean closed = new AtomicBoolean();

    // A queue, not CopyOnWriteArrayList: 600k measured send→receive pairs would otherwise
    // re-copy the backing array on every add and inflate GC pauses in the measurement itself.
    final java.util.Queue<Long> ownLatenciesNanos = new java.util.concurrent.ConcurrentLinkedQueue<>();
    final AtomicLong chatReceived = new AtomicLong();
    final AtomicLong busies = new AtomicLong();
    final AtomicLong rateLimited = new AtomicLong();
    final AtomicLong chatApplyFailed = new AtomicLong();

    private volatile int loginCode = -1;
    private volatile long loginSentNanos;
    private long pendingSendNanos;

    RawGameClient(String host, int port, String tag) throws IOException {
        this.tag = tag;
        this.socket = new Socket();
        this.socket.connect(new InetSocketAddress(host, port), 5000);
        this.socket.setTcpNoDelay(true);
        this.out = new DataOutputStream(socket.getOutputStream());
        this.in = new DataInputStream(socket.getInputStream());
        Thread reader = new Thread(this::readLoop, "raw-client-reader-" + tag);
        reader.setDaemon(true);
        reader.start();
    }

    void login(String token) throws IOException {
        loginSentNanos = System.nanoTime();
        send(MsgIds.LOGIN_REQ, com.cheng.game.protocol.LoginRequest.newBuilder()
                .setToken(token).build().toByteArray());
    }

    long loginSentNanos() {
        return loginSentNanos;
    }

    int awaitLogin(long timeoutMs) throws InterruptedException {
        return loginDone.await(timeoutMs, TimeUnit.MILLISECONDS) ? loginCode : -1;
    }

    String nickname() {
        return tag;
    }

    void sendChat(String content) throws IOException {
        pendingSendNanos = System.nanoTime();
        send(MsgIds.CHAT_REQ, com.cheng.game.protocol.ChatRequest.newBuilder()
                .setContent(content).build().toByteArray());
    }

    void sendRaw(short msgId, byte[] payload) throws IOException {
        send(msgId, payload);
    }

    boolean awaitClosed(long timeoutMs) throws InterruptedException {
        return closedLatch.await(timeoutMs, TimeUnit.MILLISECONDS);
    }

    boolean isClosed() {
        return closed.get();
    }

    List<SystemNotify> notices() {
        return notices;
    }

    private void readLoop() {
        try {
            while (true) {
                int length = in.readInt();
                short msgId = in.readShort();
                byte[] payload = in.readNBytes(length - 2);
                handle(msgId, payload);
            }
        } catch (EOFException e) {
            markClosed();
        } catch (IOException e) {
            markClosed();
        }
    }

    private void handle(short msgId, byte[] payload) {
        try {
            if (msgId == MsgIds.LOGIN_RESP) {
                loginCode = LoginResponse.parseFrom(payload).getCode();
                loginDone.countDown();
            } else if (msgId == MsgIds.SYSTEM_NOTIFY) {
                SystemNotify notify = SystemNotify.parseFrom(payload);
                notices.add(notify);
                if (notify.getReason() == com.cheng.game.protocol.NotifyReason.BUSY) {
                    busies.incrementAndGet();
                } else if (notify.getReason() == com.cheng.game.protocol.NotifyReason.RATE_LIMIT) {
                    rateLimited.incrementAndGet();
                }
            } else if (msgId == MsgIds.CHAT_MSG) {
                chatReceived.incrementAndGet();
                ChatMessage chat = ChatMessage.parseFrom(payload);
                if (chat.getNickname().equals(tag)) {
                    ownLatenciesNanos.add(System.nanoTime() - pendingSendNanos);
                }
            }
        } catch (Exception e) {
            chatApplyFailed.incrementAndGet();
        }
    }

    private void markClosed() {
        if (closed.compareAndSet(false, true)) {
            closedLatch.countDown();
            loginDone.countDown();
        }
    }

    private void send(short msgId, byte[] payload) throws IOException {
        out.writeInt(2 + payload.length);
        out.writeShort(msgId);
        out.write(payload);
        out.flush();
    }

    @Override
    public void close() {
        try {
            socket.close();
        } catch (IOException ignored) {
            // ignore
        }
        markClosed();
    }
}
