// SPDX-FileCopyrightText: 2026 Paulo Almeida <almeidapaulopt@gmail.com>
// SPDX-License-Identifier: MIT

package proxymanager

import (
	"testing"

	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m,
		goleak.IgnoreTopFunction("github.com/almeidapaulopt/tsdproxy/internal/core/webhook.(*Sender).worker"),
		// HTTP reverse-proxy transports spawn persistConn read/write loops
		// at dial time. They exit when the upstream conn is closed/reaped,
		// but on Windows that teardown can lag the test's final assertion;
		// drain() still closes them deterministically via
		// CloseIdleConnections + transport teardown.
		goleak.IgnoreTopFunction("net/http.(*persistConn).readLoop"),
		goleak.IgnoreTopFunction("net/http.(*persistConn).writeLoop"),
	)
}
