package com.cheng.game.network.session;

/**
 * Published on Netty start (stale entries from a previous process) and on shutdown
 * (the whole online set is dropped). Listeners should remove every online marker.
 */
public final class OnlineStateResetEvent {

    public static final OnlineStateResetEvent INSTANCE = new OnlineStateResetEvent();

    private OnlineStateResetEvent() {
    }
}
