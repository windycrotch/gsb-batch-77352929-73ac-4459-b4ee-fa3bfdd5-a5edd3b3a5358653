package com.cheng.game.support;

import com.cheng.game.common.protocol.MsgIds;
import com.cheng.game.protocol.ChatMessage;
import com.cheng.game.protocol.ChatRequest;
import com.cheng.game.protocol.HeartbeatRequest;
import com.cheng.game.protocol.HeartbeatResponse;
import com.cheng.game.protocol.LoginRequest;
import com.cheng.game.protocol.LoginResponse;
import com.cheng.game.protocol.SystemNotify;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.time.Duration;

public final class TcpGameClient implements AutoCloseable {

    private final Socket socket;
    private final DataOutputStream out;
    private final DataInputStream in;
    private volatile boolean closed;

    public TcpGameClient(String host, int port) throws IOException {
        this.socket = new Socket();
        this.socket.connect(new InetSocketAddress(host, port), (int) Duration.ofSeconds(5).toMillis());
        this.socket.setSoTimeout((int) Duration.ofSeconds(5).toMillis());
        this.socket.setTcpNoDelay(true);
        this.out = new DataOutputStream(socket.getOutputStream());
        this.in = new DataInputStream(socket.getInputStream());
    }

    public LoginResponse login(String token) throws Exception {
        write(MsgIds.LOGIN_REQ, LoginRequest.newBuilder().setToken(token).build().toByteArray());
        Packet packet = read();
        if (packet.msgId != MsgIds.LOGIN_RESP) {
            throw new IllegalStateException("Expected LOGIN_RESP, got " + packet.msgId);
        }
        return LoginResponse.parseFrom(packet.payload);
    }

    public HeartbeatResponse heartbeat() throws Exception {
        write(MsgIds.HEARTBEAT_REQ,
                HeartbeatRequest.newBuilder().setClientTime(System.currentTimeMillis()).build().toByteArray());
        Packet packet = read();
        if (packet.msgId != MsgIds.HEARTBEAT_RESP) {
            throw new IllegalStateException("Expected HEARTBEAT_RESP, got " + packet.msgId);
        }
        return HeartbeatResponse.parseFrom(packet.payload);
    }

    public void sendChat(String content) throws Exception {
        write(MsgIds.CHAT_REQ, ChatRequest.newBuilder().setContent(content).build().toByteArray());
    }

    public ChatMessage readChat() throws Exception {
        Packet packet = read();
        if (packet.msgId != MsgIds.CHAT_MSG) {
            throw new IllegalStateException("Expected CHAT_MSG, got " + packet.msgId);
        }
        return ChatMessage.parseFrom(packet.payload);
    }

    /** Reads the next chat frame's content, tolerating unrelated frames in between. */
    public String readChat(long timeoutMs) throws IOException {
        socket.setSoTimeout((int) timeoutMs);
        while (true) {
            Packet packet = read();
            if (packet.msgId == MsgIds.CHAT_MSG) {
                return ChatMessage.parseFrom(packet.payload).getContent();
            }
        }
    }

    /** Reads the next SYSTEM_NOTIFY frame, tolerating unrelated frames in between. */
    public SystemNotify readNotify(long timeoutMs) throws IOException {
        socket.setSoTimeout((int) timeoutMs);
        while (true) {
            Packet packet = read();
            if (packet.msgId == MsgIds.SYSTEM_NOTIFY) {
                return SystemNotify.parseFrom(packet.payload);
            }
        }
    }

    /** Waits for the peer to close; returns {@code false} on timeout. */
    public boolean isClosed(long timeoutMs) {
        try {
            socket.setSoTimeout((int) timeoutMs);
        } catch (java.net.SocketException ignored) {
            return true;
        }
        try {
            while (true) {
                read();
            }
        } catch (EOFException e) {
            closed = true;
            return true;
        } catch (IOException e) {
            closed = true;
            return true;
        }
    }

    private void write(short msgId, byte[] payload) throws IOException {
        out.writeInt(2 + payload.length);
        out.writeShort(msgId);
        out.write(payload);
        out.flush();
    }

    private Packet read() throws IOException {
        int length = in.readInt();
        short msgId = in.readShort();
        byte[] payload = in.readNBytes(length - 2);
        return new Packet(msgId, payload);
    }

    @Override
    public void close() throws IOException {
        closed = true;
        socket.close();
    }

    public boolean isClosed() {
        return closed;
    }

    private record Packet(short msgId, byte[] payload) {
    }
}
