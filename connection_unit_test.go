// Copyright (c) 2026 Broadcom, Inc. All Rights Reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package amqp091

import (
	"bufio"
	"bytes"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/goleak"
)

func TestConnectionBlockedDispatchDropsNotificationOnFullListener(t *testing.T) {
	t.Parallel()

	listener := make(chan Blocking, 1)
	listener <- Blocking{} // pre-fill to capacity

	c := &Connection{}
	c.blocks = append(c.blocks, listener)

	done := make(chan struct{})
	go func() {
		defer close(done)
		c.dispatch0(&methodFrame{Method: &connectionBlocked{Reason: "memory"}})
	}()

	select {
	case <-done:
		if len(listener) != 1 {
			t.Fatalf("expected listener to retain 1 item (notification dropped), got %d", len(listener))
		}
	case <-time.After(6 * time.Second):
		t.Fatal("connectionBlocked dispatch blocked on full listener for more than 6 seconds")
	}
}

func TestConnectionUnblockedDispatchDropsNotificationOnFullListener(t *testing.T) {
	t.Parallel()

	listener := make(chan Blocking, 1)
	listener <- Blocking{} // pre-fill to capacity

	c := &Connection{}
	c.blocks = append(c.blocks, listener)

	done := make(chan struct{})
	go func() {
		defer close(done)
		c.dispatch0(&methodFrame{Method: &connectionUnblocked{}})
	}()

	select {
	case <-done:
		if len(listener) != 1 {
			t.Fatalf("expected listener to retain 1 item (notification dropped), got %d", len(listener))
		}
	case <-time.After(6 * time.Second):
		t.Fatal("connectionUnblocked dispatch blocked on full listener for more than 6 seconds")
	}
}

func TestConnectionOpenCompleteZerosSASLCredentials(t *testing.T) {
	pa := &PlainAuth{Username: "user", Password: "secretpassword"}
	apa := &AMQPlainAuth{Username: "user", Password: "secretpassword"}

	c := &Connection{
		Config: Config{
			SASL: []Authentication{pa, apa},
		},
	}

	err := c.openComplete()
	if err != nil {
		t.Fatalf("unexpected error from openComplete: %v", err)
	}

	if pa.Password != "" {
		t.Errorf("expected PlainAuth password to be zeroed out, got %q", pa.Password)
	}

	if apa.Password != "" {
		t.Errorf("expected AMQPlainAuth password to be zeroed out, got %q", apa.Password)
	}
}

func TestConfigSetSASL(t *testing.T) {
	uri, err := ParseURI("amqp://guest:secret@localhost:5672/")
	if err != nil {
		t.Fatalf("failed to parse URI: %v", err)
	}

	config := Config{}
	err = config.setSASL(uri)
	if err != nil {
		t.Fatalf("unexpected error from setSASL: %v", err)
	}

	if len(config.SASL) != 1 {
		t.Fatalf("expected 1 SASL mechanism, got %d", len(config.SASL))
	}

	pa, ok := config.SASL[0].(*PlainAuth)
	if !ok {
		t.Fatalf("expected PlainAuth, got %T", config.SASL[0])
	}

	if pa.Username != "guest" || pa.Password != "secret" {
		t.Errorf("expected guest:secret, got %s:%s", pa.Username, pa.Password)
	}
}

func TestReconnectRestoresSASLCredentials(t *testing.T) {
	pa := &PlainAuth{Username: "user", Password: ""} // zeroed out
	c := &Connection{
		url:       "amqp://user:mysecretpassword@localhost:5672/",
		lifeCycle: newLifeCycle(),
		Config: Config{
			SASL: []Authentication{pa},
			Recovery: &Recovery{
				ReconnectionConfig: &ReconnectionConfig{
					MaxRetryCount: 1,
					RetryInterval: 1 * time.Millisecond,
				},
			},
			Dial: func(network, addr string) (net.Conn, error) {
				return nil, errors.New("mock dial error")
			},
		},
	}
	c.closed.Store(true)

	// Trigger Reconnect. It will fail due to the mock dialer, but should restore SASL first
	_ = c.Reconnect()

	if len(c.Config.SASL) != 1 {
		t.Fatalf("expected 1 SASL mechanism after Reconnect, got %d", len(c.Config.SASL))
	}

	restoredPa, ok := c.Config.SASL[0].(*PlainAuth)
	if !ok {
		t.Fatalf("expected PlainAuth after Reconnect, got %T", c.Config.SASL[0])
	}

	if restoredPa.Username != "user" || restoredPa.Password != "mysecretpassword" {
		t.Errorf("expected restored credentials to be user:mysecretpassword, got %s:%s", restoredPa.Username, restoredPa.Password)
	}
}

// customAuth is a stand-in for an Authentication mechanism beyond
// PlainAuth/AMQPlainAuth/ExternalAuth (e.g. OAuth2 token auth), used to
// verify Reconnect() preserves it rather than silently falling back to a
// URL-derived PlainAuth.
type customAuth struct {
	token string
}

func (a *customAuth) Mechanism() string { return "CUSTOM" }
func (a *customAuth) Response() string  { return a.token }

// TestReconnectRestoresCustomSASLFromOriginalClone is a follow-up to the fix
// for https://github.com/rabbitmq/amqp091-go/issues/387: Reconnect() must
// restore Config.SASL from the clone captured at initial Open
// (c.originalSASL), not re-derive it from the connection URL, so custom
// Authentication implementations survive reconnects.
func TestReconnectRestoresCustomSASLFromOriginalClone(t *testing.T) {
	custom := &customAuth{token: "opaque-token"}
	c := &Connection{
		url:       "amqp://guest:guest@localhost:5672/",
		lifeCycle: newLifeCycle(),
		Config: Config{
			Recovery: &Recovery{
				ReconnectionConfig: &ReconnectionConfig{
					MaxRetryCount: 1,
					RetryInterval: 1 * time.Millisecond,
				},
			},
			Dial: func(network, addr string) (net.Conn, error) {
				return nil, errors.New("mock dial error")
			},
		},
		originalSASL: []Authentication{custom},
	}
	c.closed.Store(true)

	// Trigger Reconnect. It will fail due to the mock dialer, but should
	// restore SASL from originalSASL first.
	_ = c.Reconnect()

	if len(c.Config.SASL) != 1 {
		t.Fatalf("expected 1 SASL mechanism after Reconnect, got %d", len(c.Config.SASL))
	}

	restored, ok := c.Config.SASL[0].(*customAuth)
	if !ok {
		t.Fatalf("expected *customAuth after Reconnect, got %T", c.Config.SASL[0])
	}

	if restored.token != "opaque-token" {
		t.Errorf("expected custom auth token to survive Reconnect, got %q", restored.token)
	}
}

// TestReconnectRestoresOutOfBandPlainAuthOverURL is a follow-up to the fix
// for https://github.com/rabbitmq/amqp091-go/issues/387: when the caller's
// PlainAuth credentials were supplied out-of-band (e.g. from secret
// management) and differ from whatever is embedded in the connection URL,
// Reconnect() must restore the caller's credentials, not the URL's.
func TestReconnectRestoresOutOfBandPlainAuthOverURL(t *testing.T) {
	pa := &PlainAuth{Username: "vault-user", Password: "vault-password"}
	c := &Connection{
		url:       "amqp://urluser:urlpassword@localhost:5672/",
		lifeCycle: newLifeCycle(),
		Config: Config{
			Recovery: &Recovery{
				ReconnectionConfig: &ReconnectionConfig{
					MaxRetryCount: 1,
					RetryInterval: 1 * time.Millisecond,
				},
			},
			Dial: func(network, addr string) (net.Conn, error) {
				return nil, errors.New("mock dial error")
			},
		},
		originalSASL: []Authentication{pa},
	}
	c.closed.Store(true)

	_ = c.Reconnect()

	if len(c.Config.SASL) != 1 {
		t.Fatalf("expected 1 SASL mechanism after Reconnect, got %d", len(c.Config.SASL))
	}

	restored, ok := c.Config.SASL[0].(*PlainAuth)
	if !ok {
		t.Fatalf("expected *PlainAuth after Reconnect, got %T", c.Config.SASL[0])
	}

	if restored == pa {
		t.Fatal("expected Reconnect to restore a clone, not the retained originalSASL pointer")
	}

	if restored.Username != "vault-user" || restored.Password != "vault-password" {
		t.Errorf("expected out-of-band credentials vault-user:vault-password to survive Reconnect, got %s:%s", restored.Username, restored.Password)
	}
}

// TestOpenInitializesMaxFrameSize verifies that Open() initializes the atomic
// maxFrameSize to frameMinSize before starting the reader goroutine. This ensures
// the reader will reject oversized frames immediately, even before connection.tune
// negotiates the actual frame size with the server, preventing a malicious server
// from forcing large buffer allocations during the handshake.
func TestOpenInitializesMaxFrameSize(t *testing.T) {
	t.Parallel()

	// Create a connection that reads EOF immediately to unblock the reader
	pr, pw := io.Pipe()
	pw.Close() // Close immediately so reader gets EOF

	mockConn := struct {
		io.Reader
		io.Writer
		io.Closer
	}{
		Reader: pr,
		Writer: pw,
		Closer: pr,
	}

	// Not checking error because it is expected to return EOF. However, Connection
	// will be initialised, and that's all we care, so that we can check FrameSize
	c, _ := Open(mockConn, Config{FrameSize: 8096}) // Any arbitrary max frame size that doesnt match minFrameSize
	if c == nil {
		t.Fatal("Open returned nil")
	}

	got := c.maxFrameSize.Load()
	if got != uint32(frameMinSize) {
		t.Errorf("maxFrameSize = %d, want %d (frameMinSize)", got, frameMinSize)
	}
}

// TestOpenMaxFrameSizeIsNotZero verifies that after Open() initializes the connection,
// maxFrameSize has been set to a non-zero value. This guards against a regression
// where maxFrameSize initialization could be accidentally removed, leaving it at
// the default zero value and allowing oversized frame allocations before negotiation.
func TestOpenMaxFrameSizeIsNotZero(t *testing.T) {
	t.Parallel()

	// Create a connection that reads EOF immediately to unblock the reader
	pr, pw := io.Pipe()
	pw.Close() // Close immediately so reader gets EOF

	mockConn := struct {
		io.Reader
		io.Writer
		io.Closer
	}{
		Reader: pr,
		Writer: pw,
		Closer: pr,
	}

	// Not checking error because it is expected to return EOF. However, Connection
	// will be initialised, and that's all we care, so that we can check FrameSize
	c, _ := Open(mockConn, Config{})
	if c == nil {
		t.Fatal("Open returned nil")
	}

	got := c.maxFrameSize.Load()
	if got == 0 {
		t.Error("maxFrameSize was not initialized; still at zero value")
	}
}

// TestReconnectResetsMaxFrameSize verifies that Reconnect() re-applies the
// frameMinSize ceiling before the new handshake, rather than reusing the
// frame_max negotiated on the previous connection (or 0, meaning unlimited).
func TestReconnectResetsMaxFrameSize(t *testing.T) {
	for _, previous := range []uint32{131072, 0} {
		c := &Connection{
			url:       "amqp://guest:guest@localhost:5672/",
			lifeCycle: newLifeCycle(),
			Config: Config{
				Recovery: &Recovery{
					ReconnectionConfig: &ReconnectionConfig{
						MaxRetryCount: 1,
						RetryInterval: 1 * time.Millisecond,
					},
				},
				Dial: func(network, addr string) (net.Conn, error) {
					client, server := net.Pipe()
					go func() {
						defer server.Close()
						if _, err := io.ReadFull(server, make([]byte, 8)); err != nil {
							return
						}
						// A method frame header declaring a payload over the pre-negotiation limit.
						header := []byte{frameMethod, 0, 0, 0, 0, 0, 0}
						binary.BigEndian.PutUint32(header[3:], frameMinSize)
						_, _ = server.Write(header)
						_, _ = io.Copy(io.Discard, server)
					}()
					return client, nil
				},
			},
		}
		c.maxFrameSize.Store(previous)
		c.closed.Store(true)

		done := make(chan error, 1)
		go func() { done <- c.Reconnect() }()

		select {
		case err := <-done:
			var amqpErr *Error
			if !errors.As(err, &amqpErr) || amqpErr.Reason != ErrFrameTooLarge.Error() {
				t.Errorf("previous maxFrameSize %d: expected Reconnect to fail with %v, got %v", previous, ErrFrameTooLarge, err)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("previous maxFrameSize %d: Reconnect did not reject the oversized pre-negotiation frame", previous)
		}
	}
}

// TestReconnectHonorsURIConnectionTimeout checks that recovery dials with the
// connection_timeout from the URI, as DialConfig does, instead of the 30s default.
func TestReconnectHonorsURIConnectionTimeout(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}

	// Accept the connection but never answer the AMQP handshake.
	accepted := make(chan net.Conn, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			close(accepted)
			return
		}
		accepted <- conn
	}()
	defer func() {
		// Closing the listener unblocks a pending Accept, so the receive
		// below cannot hang.
		ln.Close()
		if conn, ok := <-accepted; ok {
			conn.Close()
		}
	}()

	c := &Connection{
		url:       "amqp://guest:guest@" + ln.Addr().String() + "/?connection_timeout=100",
		lifeCycle: newLifeCycle(),
		Config: Config{
			Recovery: &Recovery{
				ReconnectionConfig: &ReconnectionConfig{
					MaxRetryCount: 1,
					RetryInterval: 1 * time.Millisecond,
				},
			},
		},
	}
	c.closed.Store(true)

	done := make(chan error, 1)
	go func() { done <- c.Reconnect() }()

	select {
	case err := <-done:
		var amqpErr *Error
		if !errors.As(err, &amqpErr) || amqpErr.Code != FrameError || !strings.HasSuffix(amqpErr.Reason, "i/o timeout") {
			t.Fatalf("expected Reconnect to fail with a handshake i/o timeout, got %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Reconnect ignored connection_timeout=100 and kept waiting for the handshake")
	}
}

type dummyReadWriteCloser struct{}

func (d dummyReadWriteCloser) Read(p []byte) (n int, err error)  { return 0, nil }
func (d dummyReadWriteCloser) Write(p []byte) (n int, err error) { return len(p), nil }
func (d dummyReadWriteCloser) Close() error                      { return nil }

// fakeNetConn adapts an io.ReadWriteCloser (e.g. the in-memory pipe used by
// newSession) to net.Conn, so it can be returned from a Config.Dial mock and
// drive Reconnect() against a fake in-process broker instead of a real socket.
type fakeNetConn struct {
	io.ReadWriteCloser
}

func (fakeNetConn) LocalAddr() net.Addr              { return fakeAddr{} }
func (fakeNetConn) RemoteAddr() net.Addr             { return fakeAddr{} }
func (fakeNetConn) SetDeadline(time.Time) error      { return nil }
func (fakeNetConn) SetReadDeadline(time.Time) error  { return nil }
func (fakeNetConn) SetWriteDeadline(time.Time) error { return nil }

type fakeAddr struct{}

func (fakeAddr) Network() string { return "fake" }
func (fakeAddr) String() string  { return "fake" }

// TestCloseWaitsForInFlightReconnectThenClosesRecoveredConnection forces the
// primary race Close()/Reconnect() must handle: Close() is called while
// Reconnect() is actively rebuilding the connection — past its closeInit
// check, mid AMQP handshake with the broker — not merely queued behind it
// before it started. Unlike TestReconnectAbortsWhenCloseWonTheRace (which
// covers Close() winning the race before Reconnect() begins), this drives
// Reconnect() all the way to a successful, live connection while Close() is
// blocked, to prove Close() doesn't race past a stale IsClosed() snapshot
// and instead correctly tears down the connection Reconnect() rebuilt —
// rather than returning ErrClosed early and leaking the new reader and
// heartbeater goroutines.
func TestCloseWaitsForInFlightReconnectThenClosesRecoveredConnection(t *testing.T) {
	rwc, srv := newSession(t)
	t.Cleanup(func() { _ = rwc.Close() })

	conn := &Connection{
		url:                   "amqp://guest:guest@localhost:5672/",
		conn:                  dummyReadWriteCloser{},
		writer:                &writer{bufio.NewWriter(&bytes.Buffer{})},
		channels:              make(map[uint16]*Channel),
		topologyConfiguration: make(map[uint16]*TopologyConfiguration),
		rpc:                   make(chan message),
		sends:                 make(chan time.Time, 100),
		errors:                make(chan *Error, 1),
		close:                 make(chan struct{}),
		deadlines:             make(chan readDeadliner, 100),
		lifeCycle:             newLifeCycle(),
		Config: Config{
			Vhost:  "/",
			Locale: defaultLocale,
			Recovery: &Recovery{
				ReconnectionConfig: &ReconnectionConfig{
					MaxRetryCount: 3,
					RetryInterval: time.Millisecond,
				},
			},
			Dial: func(network, addr string) (net.Conn, error) {
				return fakeNetConn{rwc}, nil
			},
		},
	}
	conn.lifeCycle.SetState(StateOpen, nil)
	conn.closed.Store(true) // simulate: connection is mid-drop, not yet reconnected

	handshakeStarted := make(chan struct{})
	proceedWithHandshake := make(chan struct{})
	go func() {
		srv.expectAMQP()
		close(handshakeStarted)
		<-proceedWithHandshake
		srv.connectionStart()
		srv.connectionTune()
		srv.recv(0, &connectionOpen{})
		srv.send(0, &connectionOpenOk{})
		// Serve the close handshake the blocked Close() call below will send
		// once Reconnect() finishes and releases c.reconnecting.
		srv.recv(0, &connectionClose{})
		srv.send(0, &connectionCloseOk{})
	}()

	reconnectDone := make(chan error, 1)
	go func() { reconnectDone <- conn.Reconnect() }()

	select {
	case <-handshakeStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("Reconnect() never reached the AMQP handshake")
	}

	// At this point Reconnect() has already swapped in the new connection,
	// released destructorM/closeM/m, and started the new reader goroutine —
	// it's now blocked in c.open() waiting on the broker, but still holds
	// c.reconnecting for the rest of the call.
	closeDone := make(chan error, 1)
	go func() { closeDone <- conn.Close() }()

	select {
	case err := <-closeDone:
		t.Fatalf("Close() returned (%v) before Reconnect() finished — it must wait on c.reconnecting", err)
	case <-time.After(200 * time.Millisecond):
	}

	close(proceedWithHandshake)

	select {
	case err := <-reconnectDone:
		if err != nil {
			t.Fatalf("Reconnect() returned error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Reconnect() did not complete after the handshake was allowed to proceed")
	}

	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("Close() returned error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Close() did not unblock/complete after Reconnect() released c.reconnecting")
	}

	if !conn.IsClosed() {
		t.Fatal("expected the rebuilt connection to be closed after Close() completed")
	}
}

// TestReconnectAbortsWhenCloseWonTheRace forces the exact interleaving that
// Close()/Reconnect() must handle: Reconnect() passes its top-of-function
// IsRecoveryEnabled() check *before* Close() marks closeInit, then blocks
// trying to acquire c.reconnecting (held here to control timing). Close()
// then marks closeInit and the lock is released, so Reconnect() must
// re-check closeInit immediately after acquiring the lock and abort, rather
// than proceeding into the retry loop (or worse, silently returning nil
// without having reconnected anything, which would skip the cleanup() that
// DefaultConnectionRecovery.OnConnectionClose triggers on a non-nil error).
func TestReconnectAbortsWhenCloseWonTheRace(t *testing.T) {
	var buf bytes.Buffer
	var dialCalled atomic.Bool
	conn := &Connection{
		conn:      dummyReadWriteCloser{},
		writer:    &writer{bufio.NewWriter(&buf)},
		rpc:       make(chan message, 2),
		close:     make(chan struct{}),
		errors:    make(chan *Error, 1),
		sends:     make(chan time.Time, 100),
		deadlines: make(chan readDeadliner, 100),
		lifeCycle: newLifeCycle(),
		Config: Config{
			Recovery: &Recovery{
				ReconnectionConfig: &ReconnectionConfig{
					MaxRetryCount: 5,
					RetryInterval: time.Millisecond,
				},
			},
			// The dialer is only ever reached from inside the retry loop,
			// which sits after the closeInit re-check.
			// If it's ever invoked, Reconnect() didn't bail out where expected.
			Dial: func(network, addr string) (net.Conn, error) {
				dialCalled.Store(true)
				return nil, errors.New("dial should not have been attempted")
			},
		},
	}
	conn.lifeCycle.SetState(StateOpen, nil)
	conn.closed.Store(true) // simulate: connection is mid-drop, not yet reconnected

	// Hold c.reconnecting ourselves so Reconnect() (started below) passes its
	// top IsRecoveryEnabled() check (closeInit is still false) and then
	// blocks waiting for this same lock.
	conn.reconnecting.Lock()

	reconnectDone := make(chan error, 1)
	go func() {
		reconnectDone <- conn.Reconnect()
	}()

	// Give the goroutine time to pass the top check and start blocking on
	// c.reconnecting.
	time.Sleep(100 * time.Millisecond)

	// Simulate Close() winning the race: mark closeInit while Reconnect() is
	// still blocked waiting for the lock we hold.
	conn.closeM.Lock()
	conn.closeInit = true
	conn.closeM.Unlock()

	// Release the lock — Reconnect() can now proceed and must re-check
	// closeInit immediately.
	conn.reconnecting.Unlock()

	select {
	case err := <-reconnectDone:
		if err != ErrClosed {
			t.Fatalf("expected ErrClosed, got %v", err)
		}
		// c.lifeCycle.SetState(StateReconnecting, ...) only happens after the
		// closeInit re-check, i.e. only if Reconnect() proceeded into the
		// retry loop. Seeing anything other than the StateOpen we set above
		// means it didn't bail out where we expect.
		if state := conn.lifeCycle.State(); state != StateOpen {
			t.Fatalf("expected lifecycle state to remain StateOpen (Reconnect() should not have touched it), got %v", state)
		}
		if dialCalled.Load() {
			t.Fatal("Reconnect() invoked the dialer — it proceeded into the retry loop instead of catching closeInit immediately")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Reconnect() did not return within 2s — it did not abort on closeInit and is stuck in its retry loop")
	}
}

// recoveringPair is a connection with two open channels whose first socket
// can be dropped, and whose redial blocks until allowRedial is closed.
type recoveringPair struct {
	conn        *Connection
	ch1, ch2    *Channel
	srv1, srv2  *server
	allowRedial chan struct{}
	states      chan *StateChanged
}

func newRecoveringPair(t *testing.T) *recoveringPair {
	t.Helper()
	rwc1, srv1 := newSession(t)
	rwc2, srv2 := newSession(t)
	t.Cleanup(func() {
		_ = rwc1.Close()
		_ = rwc2.Close()
	})

	allowRedial := make(chan struct{})
	var dials atomic.Int32
	dial := func(network, addr string) (net.Conn, error) {
		switch dials.Add(1) {
		case 1:
			return fakeNetConn{rwc1}, nil
		case 2:
			<-allowRedial
			return fakeNetConn{rwc2}, nil
		default:
			return nil, errors.New("unexpected redial")
		}
	}

	go func() {
		srv1.connectionOpen()
		srv1.channelOpen(1)
		srv1.channelOpen(2)
	}()

	conn, err := DialConfig("amqp://guest:guest@localhost:5672/", Config{
		Dial: dial,
		Recovery: &Recovery{
			ReconnectionConfig: &ReconnectionConfig{MaxRetryCount: 2, RetryInterval: time.Millisecond},
		},
	})
	if err != nil {
		t.Fatalf("DialConfig: %v", err)
	}
	ch1, err := conn.Channel()
	if err != nil {
		t.Fatalf("ch1: %v", err)
	}
	ch2, err := conn.Channel()
	if err != nil {
		t.Fatalf("ch2: %v", err)
	}

	states := make(chan *StateChanged, 10)
	conn.NotifyStateChange(states)

	return &recoveringPair{conn: conn, ch1: ch1, ch2: ch2, srv1: srv1, srv2: srv2, allowRedial: allowRedial, states: states}
}

// recoverOnlyCh2 lets the redial through, serves a recovery that reopens only
// channel 2, and waits for the connection to reach StateOpen.
func (p *recoveringPair) recoverOnlyCh2(t *testing.T) {
	t.Helper()
	go func() {
		p.srv2.connectionOpen()
		p.srv2.channelOpen(2)
		p.srv2.connectionClose()
	}()
	close(p.allowRedial)

	if got := waitForLifeCycleState(t, p.states, StateOpen, StateClosed); got != StateOpen {
		t.Fatalf("expected recovery to reach StateOpen, got %v", got)
	}
	if p.ch2.IsClosed() {
		t.Fatal("expected ch2 to be recovered")
	}
}

func assertChannelTornDown(t *testing.T, conn *Connection, ch *Channel, closes chan *Error) {
	t.Helper()
	if state := ch.lifeCycle.State(); state != StateClosed {
		t.Fatalf("expected channel %d in StateClosed, got %v", ch.id, state)
	}
	select {
	case _, ok := <-closes:
		if ok {
			t.Fatalf("expected channel %d NotifyClose listener to be closed", ch.id)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("channel %d NotifyClose listener was not closed", ch.id)
	}
	conn.m.Lock()
	_, registered := conn.channels[ch.id]
	conn.m.Unlock()
	if registered {
		t.Fatalf("expected channel %d to be removed from the connection", ch.id)
	}
}

// waitForLifeCycleState returns the first state in want that states reports,
// failing the test if none arrives within the timeout.
func waitForLifeCycleState(t *testing.T, states chan *StateChanged, want ...LifeCycleState) LifeCycleState {
	t.Helper()
	timeout := time.After(5 * time.Second)
	for {
		select {
		case sc := <-states:
			for _, w := range want {
				if sc.To == w {
					return sc.To
				}
			}
		case <-timeout:
			t.Fatalf("timed out waiting for state %v", want)
		}
	}
}

// TestChannelCloseDuringConnectionRecovery covers
// https://github.com/rabbitmq/amqp091-go/issues/426: closing one channel while
// the connection is recovering must not make recovery fail for the others.
func TestChannelCloseDuringConnectionRecovery(t *testing.T) {
	p := newRecoveringPair(t)
	closes := p.ch1.NotifyClose(make(chan *Error, 1))

	_ = p.srv1.S.Close()
	waitForLifeCycleState(t, p.states, StateReconnecting)
	if e := <-closes; e == nil {
		t.Fatal("expected the connection drop error on NotifyClose")
	}

	if err := p.ch1.Close(); err != nil {
		t.Fatalf("ch1.Close() during recovery: %v", err)
	}

	p.recoverOnlyCh2(t)
	assertChannelTornDown(t, p.conn, p.ch1, closes)

	if err := p.conn.Close(); err != nil {
		t.Fatalf("conn.Close(): %v", err)
	}
}

// TestChannelCloseRacingConnectionDrop covers a Close() whose channel.close is
// cut off by the connection dropping: recovery must skip the channel and tear
// it down.
func TestChannelCloseRacingConnectionDrop(t *testing.T) {
	p := newRecoveringPair(t)
	closes := p.ch1.NotifyClose(make(chan *Error, 1))

	closed := make(chan error, 1)
	go func() { closed <- p.ch1.Close() }()

	p.srv1.recv(1, &channelClose{})
	_ = p.srv1.S.Close()

	select {
	case err := <-closed:
		t.Logf("ch1.Close() returned: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("ch1.Close() did not return after the connection dropped")
	}
	waitForLifeCycleState(t, p.states, StateReconnecting)
	if e := <-closes; e == nil {
		t.Fatal("expected the connection drop error on NotifyClose")
	}

	p.recoverOnlyCh2(t)
	assertChannelTornDown(t, p.conn, p.ch1, closes)

	if err := p.conn.Close(); err != nil {
		t.Fatalf("conn.Close(): %v", err)
	}
}

// TestReopenIfClosedSkipsClosedChannel covers
// https://github.com/rabbitmq/amqp091-go/issues/442: topology recovery must
// not re-register a channel the application closed.
func TestReopenIfClosedSkipsClosedChannel(t *testing.T) {
	rwc, srv := newSession(t)
	t.Cleanup(func() { _ = rwc.Close() })

	go func() {
		srv.connectionOpen()
		srv.channelOpen(1)
		srv.connectionClose()
	}()

	conn, err := DialConfig("amqp://guest:guest@localhost:5672/", Config{
		Dial:     func(network, addr string) (net.Conn, error) { return fakeNetConn{rwc}, nil },
		Recovery: &Recovery{},
	})
	if err != nil {
		t.Fatalf("DialConfig: %v", err)
	}
	ch, err := conn.Channel()
	if err != nil {
		t.Fatalf("Channel: %v", err)
	}
	closes := ch.NotifyClose(make(chan *Error, 1))

	// Simulate a broker soft error during topology recovery, which leaves the
	// channel closed but registered, followed by an application Close().
	ch.recoveringTopology.Store(true)
	ch.shutdown(&Error{Code: PreconditionFailed, Reason: "test"})
	if err := ch.Close(); err != nil {
		t.Fatalf("ch.Close(): %v", err)
	}

	ch.reopenIfClosed()
	ch.recoveringTopology.Store(false)
	assertChannelTornDown(t, conn, ch, closes)

	if err := conn.Close(); err != nil {
		t.Fatalf("conn.Close(): %v", err)
	}
}

// TestReopenIfClosedTearsDownChannelClosedDuringReopen covers a Close() that
// waits for an in-flight reopen which then fails: the channel must be torn
// down rather than left closed but registered.
func TestReopenIfClosedTearsDownChannelClosedDuringReopen(t *testing.T) {
	rwc, srv := newSession(t)
	t.Cleanup(func() { _ = rwc.Close() })

	reopenSent := make(chan struct{})
	rejectReopen := make(chan struct{})
	go func() {
		srv.connectionOpen()
		srv.channelOpen(1)
		srv.recv(1, &channelOpen{})
		close(reopenSent)
		<-rejectReopen
		srv.send(1, &channelClose{ReplyCode: PreconditionFailed, ReplyText: "test"})
		srv.recv(1, &channelCloseOk{})
		srv.connectionClose()
	}()

	conn, err := DialConfig("amqp://guest:guest@localhost:5672/", Config{
		Dial:     func(network, addr string) (net.Conn, error) { return fakeNetConn{rwc}, nil },
		Recovery: &Recovery{},
	})
	if err != nil {
		t.Fatalf("DialConfig: %v", err)
	}
	ch, err := conn.Channel()
	if err != nil {
		t.Fatalf("Channel: %v", err)
	}
	closes := ch.NotifyClose(make(chan *Error, 1))

	ch.recoveringTopology.Store(true)
	ch.shutdown(&Error{Code: PreconditionFailed, Reason: "test"})

	reopened := make(chan struct{})
	go func() {
		ch.reopenIfClosed()
		close(reopened)
	}()
	select {
	case <-reopenSent:
	case <-time.After(5 * time.Second):
		t.Fatal("reopenIfClosed() did not send channel.open")
	}

	closed := make(chan error, 1)
	go func() { closed <- ch.Close() }()
	deadline := time.Now().Add(5 * time.Second)
	for !ch.closeInit.Load() {
		if time.Now().After(deadline) {
			t.Fatal("ch.Close() did not mark the channel as closing")
		}
		time.Sleep(time.Millisecond)
	}
	select {
	case err := <-closed:
		t.Fatalf("ch.Close() returned %v before the reopen finished", err)
	default:
	}
	close(rejectReopen)

	select {
	case <-reopened:
	case <-time.After(5 * time.Second):
		t.Fatal("reopenIfClosed() did not return after the reopen was rejected")
	}
	select {
	case err := <-closed:
		if err != nil {
			t.Fatalf("ch.Close(): %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("ch.Close() did not return")
	}
	ch.recoveringTopology.Store(false)
	assertChannelTornDown(t, conn, ch, closes)

	if err := conn.Close(); err != nil {
		t.Fatalf("conn.Close(): %v", err)
	}
}

// TestChannelRecoveryReportsOpenAfterTopology covers
// https://github.com/rabbitmq/amqp091-go/issues/427 for channel-level
// recovery: the channel stays in StateReconnecting while its topology is
// redeclared, a reopen after a rejected redeclare doesn't report it open, and
// its StateOpen transition carries the skipped entity.
func TestChannelRecoveryReportsOpenAfterTopology(t *testing.T) {
	rwc, srv := newSession(t)
	t.Cleanup(func() { _ = rwc.Close() })

	redeclaring := make(chan struct{})
	reject := make(chan struct{})
	go func() {
		srv.connectionOpen()
		srv.channelOpen(1)
		srv.recv(1, &exchangeDeclare{})
		srv.send(1, &exchangeDeclareOk{})

		srv.send(1, &channelClose{ReplyCode: PreconditionFailed, ReplyText: "test"})
		srv.recv(1, &channelCloseOk{})
		srv.channelOpen(1)
		srv.recv(1, &exchangeDeclare{})
		close(redeclaring)
		<-reject
		srv.send(1, &channelClose{ReplyCode: PreconditionFailed, ReplyText: "test"})
		srv.recv(1, &channelCloseOk{})
		srv.channelOpen(1)
		srv.connectionClose()
	}()

	conn, err := DialConfig("amqp://guest:guest@localhost:5672/", Config{
		Dial:     func(network, addr string) (net.Conn, error) { return fakeNetConn{rwc}, nil },
		Recovery: &Recovery{},
	})
	if err != nil {
		t.Fatalf("DialConfig: %v", err)
	}
	ch, err := conn.Channel()
	if err != nil {
		t.Fatalf("Channel: %v", err)
	}
	states := make(chan *StateChanged, 10)
	ch.NotifyStateChange(states)
	if err := ch.ExchangeDeclare("x", "direct", false, false, false, false, nil); err != nil {
		t.Fatalf("ExchangeDeclare: %v", err)
	}

	select {
	case <-redeclaring:
	case <-time.After(5 * time.Second):
		t.Fatal("channel recovery did not redeclare the exchange")
	}
	if got := waitForLifeCycleState(t, states, StateReconnecting); got != StateReconnecting {
		t.Fatalf("expected StateReconnecting, got %v", got)
	}
	if state := ch.lifeCycle.State(); state != StateReconnecting {
		t.Fatalf("expected the channel in StateReconnecting during the redeclare, got %v", state)
	}
	close(reject)

	var sc *StateChanged
	select {
	case sc = <-states:
	case <-time.After(5 * time.Second):
		t.Fatal("channel did not reach StateOpen")
	}
	if sc.From != StateReconnecting || sc.To != StateOpen {
		t.Fatalf("expected StateReconnecting→StateOpen, got %v", sc)
	}
	if len(sc.SkippedTopologyEntities) != 1 || sc.SkippedTopologyEntities[0].EntityName != "x" {
		t.Fatalf("expected exchange x as the only skipped entity, got %v", sc.SkippedTopologyEntities)
	}

	if err := conn.Close(); err != nil {
		t.Fatalf("conn.Close(): %v", err)
	}
}

// TestConnectionRecoveryReportsChannelOpenAfterTopology covers
// https://github.com/rabbitmq/amqp091-go/issues/427 for connection-level
// recovery: a reopened channel stays in StateReconnecting until topology
// recovery is done, and reaches StateOpen before the connection does.
func TestConnectionRecoveryReportsChannelOpenAfterTopology(t *testing.T) {
	rwc1, srv1 := newSession(t)
	rwc2, srv2 := newSession(t)
	t.Cleanup(func() {
		_ = rwc1.Close()
		_ = rwc2.Close()
	})

	var dials atomic.Int32
	dial := func(network, addr string) (net.Conn, error) {
		if dials.Add(1) == 1 {
			return fakeNetConn{rwc1}, nil
		}
		return fakeNetConn{rwc2}, nil
	}

	go func() {
		srv1.connectionOpen()
		srv1.channelOpen(1)
		srv1.recv(1, &exchangeDeclare{})
		srv1.send(1, &exchangeDeclareOk{})
	}()

	conn, err := DialConfig("amqp://guest:guest@localhost:5672/", Config{
		Dial: dial,
		Recovery: &Recovery{
			ReconnectionConfig: &ReconnectionConfig{MaxRetryCount: 2, RetryInterval: time.Millisecond},
		},
	})
	if err != nil {
		t.Fatalf("DialConfig: %v", err)
	}
	ch, err := conn.Channel()
	if err != nil {
		t.Fatalf("Channel: %v", err)
	}
	if err := ch.ExchangeDeclare("x", "direct", false, false, false, false, nil); err != nil {
		t.Fatalf("ExchangeDeclare: %v", err)
	}
	connStates := make(chan *StateChanged, 10)
	conn.NotifyStateChange(connStates)
	chStates := make(chan *StateChanged, 10)
	ch.NotifyStateChange(chStates)

	redeclaring := make(chan struct{})
	release := make(chan struct{})
	go func() {
		srv2.connectionOpen()
		srv2.channelOpen(1)
		srv2.recv(1, &exchangeDeclare{})
		close(redeclaring)
		<-release
		srv2.send(1, &exchangeDeclareOk{})
		srv2.connectionClose()
	}()
	_ = srv1.S.Close()

	select {
	case <-redeclaring:
	case <-time.After(5 * time.Second):
		t.Fatal("connection recovery did not redeclare the exchange")
	}
	waitForLifeCycleState(t, connStates, StateReconnecting)
	waitForLifeCycleState(t, chStates, StateReconnecting)
	if state := ch.lifeCycle.State(); state != StateReconnecting {
		t.Fatalf("expected the channel in StateReconnecting during the redeclare, got %v", state)
	}
	close(release)

	waitForLifeCycleState(t, connStates, StateOpen)
	if state := ch.lifeCycle.State(); state != StateOpen {
		t.Fatalf("expected the channel in StateOpen once the connection is, got %v", state)
	}

	if err := conn.Close(); err != nil {
		t.Fatalf("conn.Close(): %v", err)
	}
}

// TestChannelRecoveryIgnoresStaleCloseError checks that the close error of a
// failed channel recovery attempt, handled after a later attempt reopened the
// channel, doesn't replay the channel's topology once it is open.
func TestChannelRecoveryIgnoresStaleCloseError(t *testing.T) {
	rwc, srv := newSession(t)
	t.Cleanup(func() { _ = rwc.Close() })

	afterRecovery := make(chan []message, 1)
	handled := make(chan struct{}, 2)
	go func() {
		srv.connectionOpen()
		srv.channelOpen(1)
		srv.recv(1, &basicQos{})
		srv.send(1, &basicQosOk{})
		srv.recv(1, &exchangeDeclare{})
		srv.send(1, &exchangeDeclareOk{})
		srv.recv(1, &queueDeclare{})
		srv.send(1, &channelClose{ReplyCode: NotFound, ReplyText: "NOT_FOUND - no queue"})
		srv.recv(1, &channelCloseOk{})

		// The first attempt fails while restoring QoS. Its close error waits
		// in watchChannel's listener while recovery retries.
		srv.channelOpen(1)
		srv.recv(1, &basicQos{})
		srv.send(1, &channelClose{ReplyCode: NotFound, ReplyText: "NOT_FOUND - simulated"})
		srv.recv(1, &channelCloseOk{})

		srv.channelOpen(1)
		srv.recv(1, &basicQos{})
		srv.send(1, &basicQosOk{})
		srv.recv(1, &exchangeDeclare{})
		srv.send(1, &exchangeDeclareOk{})

		afterRecovery <- methodsUntilConnectionClose(srv)
	}()

	conn, err := DialConfig("amqp://guest:guest@localhost:5672/", Config{
		Dial: func(network, addr string) (net.Conn, error) { return fakeNetConn{rwc}, nil },
		Recovery: &Recovery{
			ReconnectionConfig: &ReconnectionConfig{MaxRetryCount: 2, RetryInterval: time.Millisecond},
			ConnectionRecovery: signalChannelCloseRecovery{&DefaultConnectionRecovery{}, handled},
		},
	})
	if err != nil {
		t.Fatalf("DialConfig: %v", err)
	}
	ch, err := conn.Channel()
	if err != nil {
		t.Fatalf("Channel: %v", err)
	}
	if err := ch.Qos(10, 0, false); err != nil {
		t.Fatalf("Qos: %v", err)
	}
	if err := ch.ExchangeDeclare("x", "direct", false, false, false, false, nil); err != nil {
		t.Fatalf("ExchangeDeclare: %v", err)
	}
	states := make(chan *StateChanged, 10)
	ch.NotifyStateChange(states)

	if _, err := ch.QueueDeclarePassive("missing", false, false, false, false, nil); err == nil {
		t.Fatal("expected the passive declare to fail")
	}
	waitForLifeCycleState(t, states, StateOpen)
	// The soft error, then the stale close error of the failed attempt.
	for i := 0; i < 2; i++ {
		select {
		case <-handled:
		case <-time.After(5 * time.Second):
			t.Fatalf("channel close error %d was not handled", i+1)
		}
	}

	if err := conn.Close(); err != nil {
		t.Fatalf("conn.Close(): %v", err)
	}
	select {
	case methods := <-afterRecovery:
		if len(methods) != 0 {
			t.Fatalf("expected nothing sent on the channel after it was recovered, got %d methods starting with %T", len(methods), methods[0])
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the server did not receive connection.close")
	}
}

type signalChannelCloseRecovery struct {
	*DefaultConnectionRecovery
	handled chan struct{}
}

func (r signalChannelCloseRecovery) OnChannelClose(ch *Channel, err *Error) {
	r.DefaultConnectionRecovery.OnChannelClose(ch, err)
	select {
	case r.handled <- struct{}{}:
	default:
	}
}

// TestChannelRecoveryLeavesStateOpenToConnectionRecovery covers a connection
// drop during channel-level topology recovery: the channel-level pass must not
// report the channel open while connection recovery is redeclaring on it.
func TestChannelRecoveryLeavesStateOpenToConnectionRecovery(t *testing.T) {
	rwc1, srv1 := newSession(t)
	rwc2, srv2 := newSession(t)
	t.Cleanup(func() {
		_ = rwc1.Close()
		_ = rwc2.Close()
	})

	var dials atomic.Int32
	dial := func(network, addr string) (net.Conn, error) {
		if dials.Add(1) == 1 {
			return fakeNetConn{rwc1}, nil
		}
		return fakeNetConn{rwc2}, nil
	}

	channelReplaying := make(chan struct{})
	go func() {
		srv1.connectionOpen()
		srv1.channelOpen(1)
		srv1.recv(1, &exchangeDeclare{})
		srv1.send(1, &exchangeDeclareOk{})
		srv1.recv(1, &queueDeclare{})
		srv1.send(1, &channelClose{ReplyCode: NotFound, ReplyText: "NOT_FOUND - no queue"})
		srv1.recv(1, &channelCloseOk{})
		srv1.channelOpen(1)
		srv1.recv(1, &exchangeDeclare{})
		close(channelReplaying)
	}()

	connReplaying := make(chan struct{})
	release := make(chan struct{})
	go func() {
		srv2.connectionOpen()
		srv2.channelOpen(1)
		srv2.recv(1, &exchangeDeclare{})
		close(connReplaying)
		<-release
		srv2.send(1, &exchangeDeclareOk{})
		srv2.connectionClose()
	}()

	channelRecovered := make(chan struct{}, 1)
	conn, err := DialConfig("amqp://guest:guest@localhost:5672/", Config{
		Dial: dial,
		Recovery: &Recovery{
			ReconnectionConfig: &ReconnectionConfig{MaxRetryCount: 2, RetryInterval: time.Millisecond},
			ConnectionRecovery: signalChannelCloseRecovery{&DefaultConnectionRecovery{}, channelRecovered},
			// Holds the channel-level pass, whose redeclare failed with the
			// connection drop, until connection recovery is redeclaring.
			OnTopologyEntityError: func(*Connection, TopologyRecoveryEntity) bool {
				select {
				case <-connReplaying:
				case <-time.After(5 * time.Second):
				}
				return true
			},
		},
	})
	if err != nil {
		t.Fatalf("DialConfig: %v", err)
	}
	ch, err := conn.Channel()
	if err != nil {
		t.Fatalf("Channel: %v", err)
	}
	if err := ch.ExchangeDeclare("x", "direct", false, false, false, false, nil); err != nil {
		t.Fatalf("ExchangeDeclare: %v", err)
	}
	connStates := make(chan *StateChanged, 10)
	conn.NotifyStateChange(connStates)

	if _, err := ch.QueueDeclarePassive("missing", false, false, false, false, nil); err == nil {
		t.Fatal("expected the passive declare to fail")
	}
	select {
	case <-channelReplaying:
	case <-time.After(5 * time.Second):
		t.Fatal("channel recovery did not redeclare the exchange")
	}
	_ = srv1.S.Close()

	select {
	case <-channelRecovered:
	case <-time.After(10 * time.Second):
		t.Fatal("channel recovery did not finish")
	}
	if state := ch.lifeCycle.State(); state != StateReconnecting {
		t.Fatalf("expected the channel in StateReconnecting during connection recovery's redeclare, got %v", state)
	}
	close(release)

	waitForLifeCycleState(t, connStates, StateOpen)
	if state := ch.lifeCycle.State(); state != StateOpen {
		t.Fatalf("expected the channel in StateOpen once the connection is, got %v", state)
	}

	if err := conn.Close(); err != nil {
		t.Fatalf("conn.Close(): %v", err)
	}
}

// TestChannelReconnectAfterTeardown checks that a channel torn down after its
// recovery gave up can't be reopened: Reconnect sends nothing and the channel
// stays in StateClosed.
func TestChannelReconnectAfterTeardown(t *testing.T) {
	rwc, srv := newSession(t)
	t.Cleanup(func() { _ = rwc.Close() })

	go func() {
		srv.connectionOpen()
		srv.channelOpen(1)
		srv.connectionClose()
	}()

	conn, err := DialConfig("amqp://guest:guest@localhost:5672/", Config{
		Dial:     func(network, addr string) (net.Conn, error) { return fakeNetConn{rwc}, nil },
		Recovery: &Recovery{},
	})
	if err != nil {
		t.Fatalf("DialConfig: %v", err)
	}
	ch, err := conn.Channel()
	if err != nil {
		t.Fatalf("Channel: %v", err)
	}

	ch.cleanup(errors.New("channel recovery gave up"))
	conn.releaseChannel(ch)

	reconnected := make(chan error, 1)
	go func() { reconnected <- ch.Reconnect() }()
	select {
	case err := <-reconnected:
		if !errors.Is(err, ErrClosed) {
			t.Fatalf("expected ErrClosed from Reconnect, got %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Reconnect did not return")
	}
	if state := ch.lifeCycle.State(); state != StateClosed {
		t.Fatalf("expected the channel in StateClosed, got %v", state)
	}

	if err := conn.Close(); err != nil {
		t.Fatalf("conn.Close(): %v", err)
	}
}

// TestConnectionReconnectAfterRecoveryGaveUp checks that a connection whose
// recovery gave up can't be reopened: Reconnect doesn't dial and the
// connection stays in StateClosed.
func TestConnectionReconnectAfterRecoveryGaveUp(t *testing.T) {
	rwc, srv := newSession(t)
	t.Cleanup(func() { _ = rwc.Close() })

	var dials atomic.Int32
	dial := func(network, addr string) (net.Conn, error) {
		if dials.Add(1) == 1 {
			return fakeNetConn{rwc}, nil
		}
		return nil, errors.New("broker unreachable")
	}

	go srv.connectionOpen()

	conn, err := DialConfig("amqp://guest:guest@localhost:5672/", Config{
		Dial: dial,
		Recovery: &Recovery{
			ReconnectionConfig: &ReconnectionConfig{MaxRetryCount: 1, RetryInterval: time.Millisecond},
		},
	})
	if err != nil {
		t.Fatalf("DialConfig: %v", err)
	}
	states := make(chan *StateChanged, 10)
	conn.NotifyStateChange(states)

	_ = srv.S.Close()
	waitForLifeCycleState(t, states, StateClosed)

	if err := conn.Reconnect(); !errors.Is(err, ErrClosed) {
		t.Fatalf("expected ErrClosed from Reconnect, got %v", err)
	}
	if n := dials.Load(); n != 2 {
		t.Fatalf("expected the initial dial and one recovery attempt, got %d dials", n)
	}
	if state := conn.lifeCycle.State(); state != StateClosed {
		t.Fatalf("expected the connection in StateClosed, got %v", state)
	}
}

// methodsUntilConnectionClose returns the methods the client sends until
// connection.close, which it answers.
func methodsUntilConnectionClose(srv *server) []message {
	var methods []message
	for {
		f, err := srv.r.ReadFrame()
		if err != nil {
			return methods
		}
		mf, ok := f.(*methodFrame)
		if !ok {
			continue
		}
		if _, ok := mf.Method.(*connectionClose); ok {
			srv.send(0, &connectionCloseOk{})
			return methods
		}
		methods = append(methods, mf.Method)
	}
}

type signalConnectionCloseRecovery struct {
	*DefaultConnectionRecovery
	handled chan struct{}
}

func (r signalConnectionCloseRecovery) OnConnectionClose(conn *Connection, err *Error) {
	r.DefaultConnectionRecovery.OnConnectionClose(conn, err)
	select {
	case r.handled <- struct{}{}:
	default:
	}
}

// TestChannelRecoveryGivesUpWithoutRestarting covers
// https://github.com/rabbitmq/amqp091-go/issues/441: the close error of a
// failed channel recovery attempt, handled after recovery gave up, doesn't
// reopen the channel on its released id.
func TestChannelRecoveryGivesUpWithoutRestarting(t *testing.T) {
	rwc, srv := newSession(t)
	t.Cleanup(func() { _ = rwc.Close() })

	afterGivingUp := make(chan []message, 1)
	go func() {
		srv.connectionOpen()
		srv.channelOpen(1)
		srv.recv(1, &basicQos{})
		srv.send(1, &basicQosOk{})
		srv.recv(1, &queueDeclare{})
		srv.send(1, &channelClose{ReplyCode: NotFound, ReplyText: "NOT_FOUND - no queue"})
		srv.recv(1, &channelCloseOk{})
		srv.channelOpen(1)
		srv.recv(1, &basicQos{})
		srv.send(1, &channelClose{ReplyCode: NotFound, ReplyText: "NOT_FOUND - simulated"})
		srv.recv(1, &channelCloseOk{})
		afterGivingUp <- methodsUntilConnectionClose(srv)
	}()

	handled := make(chan struct{}, 2)
	conn, err := DialConfig("amqp://guest:guest@localhost:5672/", Config{
		Dial: func(network, addr string) (net.Conn, error) { return fakeNetConn{rwc}, nil },
		Recovery: &Recovery{
			ReconnectionConfig: &ReconnectionConfig{MaxRetryCount: 1, RetryInterval: time.Millisecond},
			ConnectionRecovery: signalChannelCloseRecovery{&DefaultConnectionRecovery{}, handled},
		},
	})
	if err != nil {
		t.Fatalf("DialConfig: %v", err)
	}
	ch, err := conn.Channel()
	if err != nil {
		t.Fatalf("Channel: %v", err)
	}
	if err := ch.Qos(10, 0, false); err != nil {
		t.Fatalf("Qos: %v", err)
	}

	if _, err := ch.QueueDeclarePassive("missing", false, false, false, false, nil); err == nil {
		t.Fatal("expected the passive declare to fail")
	}
	// The soft error, then the close error of the failed attempt.
	for i := 0; i < 2; i++ {
		select {
		case <-handled:
		case <-time.After(5 * time.Second):
			t.Fatalf("channel close error %d was not handled", i+1)
		}
	}
	if state := ch.lifeCycle.State(); state != StateClosed {
		t.Fatalf("expected the channel in StateClosed, got %v", state)
	}

	if err := conn.Close(); err != nil {
		t.Fatalf("conn.Close(): %v", err)
	}
	select {
	case methods := <-afterGivingUp:
		if len(methods) != 0 {
			t.Fatalf("expected nothing sent after recovery gave up, got %d methods starting with %T", len(methods), methods[0])
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the server did not receive connection.close")
	}
}

// TestConnectionRecoveryGivesUpWithoutRestarting covers
// https://github.com/rabbitmq/amqp091-go/issues/425: the close error of a
// failed connection recovery attempt, handled after recovery gave up, doesn't
// redial and revive the connection.
func TestConnectionRecoveryGivesUpWithoutRestarting(t *testing.T) {
	rwc1, srv1 := newSession(t)
	rwc2, srv2 := newSession(t)
	t.Cleanup(func() {
		_ = rwc1.Close()
		_ = rwc2.Close()
	})

	var dials atomic.Int32
	dial := func(network, addr string) (net.Conn, error) {
		switch dials.Add(1) {
		case 1:
			return fakeNetConn{rwc1}, nil
		case 2:
			return fakeNetConn{rwc2}, nil
		default:
			return nil, errors.New("unexpected redial")
		}
	}

	go func() {
		srv1.connectionOpen()
		srv1.channelOpen(1)
	}()

	handled := make(chan struct{}, 2)
	conn, err := DialConfig("amqp://guest:guest@localhost:5672/", Config{
		Dial: dial,
		Recovery: &Recovery{
			ReconnectionConfig: &ReconnectionConfig{MaxRetryCount: 1, RetryInterval: time.Millisecond},
			ConnectionRecovery: signalConnectionCloseRecovery{&DefaultConnectionRecovery{}, handled},
		},
	})
	if err != nil {
		t.Fatalf("DialConfig: %v", err)
	}
	ch, err := conn.Channel()
	if err != nil {
		t.Fatalf("Channel: %v", err)
	}

	// The recovery attempt completes the handshake, then loses the socket on
	// channel.open, so its reader reports an error of its own.
	go func() {
		srv2.connectionOpen()
		srv2.recv(1, &channelOpen{})
		_ = srv2.S.Close()
	}()
	_ = srv1.S.Close()

	// The first connection's close error, then the failed attempt's.
	for i := 0; i < 2; i++ {
		select {
		case <-handled:
		case <-time.After(5 * time.Second):
			t.Fatalf("connection close error %d was not handled", i+1)
		}
	}
	if n := dials.Load(); n != 2 {
		t.Fatalf("expected the initial dial and one recovery attempt, got %d dials", n)
	}
	if state := conn.lifeCycle.State(); state != StateClosed {
		t.Fatalf("expected the connection in StateClosed, got %v", state)
	}
	if state := ch.lifeCycle.State(); state != StateClosed {
		t.Fatalf("expected the channel in StateClosed, got %v", state)
	}
	if _, err := conn.Channel(); !errors.Is(err, ErrClosed) {
		t.Fatalf("expected ErrClosed from Channel(), got %v", err)
	}
}

type ignoreChannelCloseRecovery struct{ *DefaultConnectionRecovery }

func (ignoreChannelCloseRecovery) OnChannelClose(*Channel, *Error) {}

// TestCloseTearsDownChannelKeptAfterSoftError covers a channel closed by a
// broker soft error and left unrecovered: a later Close() must tear it down.
func TestCloseTearsDownChannelKeptAfterSoftError(t *testing.T) {
	rwc, srv := newSession(t)
	t.Cleanup(func() { _ = rwc.Close() })

	softError := make(chan struct{})
	go func() {
		srv.connectionOpen()
		srv.channelOpen(1)
		<-softError
		srv.send(1, &channelClose{ReplyCode: PreconditionFailed, ReplyText: "test"})
		srv.recv(1, &channelCloseOk{})
		srv.connectionClose()
	}()

	conn, err := DialConfig("amqp://guest:guest@localhost:5672/", Config{
		Dial: func(network, addr string) (net.Conn, error) { return fakeNetConn{rwc}, nil },
		Recovery: &Recovery{
			ConnectionRecovery: ignoreChannelCloseRecovery{&DefaultConnectionRecovery{}},
		},
	})
	if err != nil {
		t.Fatalf("DialConfig: %v", err)
	}
	ch, err := conn.Channel()
	if err != nil {
		t.Fatalf("Channel: %v", err)
	}
	closes := ch.NotifyClose(make(chan *Error, 1))

	close(softError)
	select {
	case err := <-closes:
		if err == nil || err.Code != PreconditionFailed {
			t.Fatalf("expected a PRECONDITION_FAILED close, got %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("channel was not closed by the soft error")
	}

	if err := ch.Close(); err != nil {
		t.Fatalf("ch.Close(): %v", err)
	}
	assertChannelTornDown(t, conn, ch, closes)

	if err := conn.Close(); err != nil {
		t.Fatalf("conn.Close(): %v", err)
	}
}

// TestDialConfigDefaultsFrameSizeWhenUnset verifies that a caller who never
// touches Config.FrameSize (the common case for Dial/DialTLS/DialConfig) does
// not silently negotiate an "unlimited" frame size just because the broker
// also happens to propose FrameMax 0. DialConfig must fill in defaultFrameSize
// before the handshake, so the mutual-zero case only happens when the caller
// explicitly opted in via a negative FrameSize.
func TestDialConfigDefaultsFrameSizeWhenUnset(t *testing.T) {
	rwc, srv := newSession(t)
	t.Cleanup(func() { rwc.Close() })

	go func() {
		srv.expectAMQP()
		srv.connectionStart()
		srv.send(0, &connectionTune{ChannelMax: 11, FrameMax: 0, Heartbeat: 10})
		srv.recv(0, &srv.tune)
		srv.recv(0, &connectionOpen{})
		srv.send(0, &connectionOpenOk{})
	}()

	config := defaultConfig()
	config.Dial = func(network, addr string) (net.Conn, error) {
		return fakeNetConn{rwc}, nil
	}

	c, err := DialConfig("amqp://guest:guest@localhost/", config)
	if err != nil {
		t.Fatalf("DialConfig failed: %v", err)
	}

	if c.Config.FrameSize != defaultFrameSize {
		t.Fatalf("expected negotiated FrameSize %d (defaultFrameSize), got %d", defaultFrameSize, c.Config.FrameSize)
	}
}

// TestDialConfigFailedHandshakeWithRecoveryDoesNotLeak covers
// https://github.com/rabbitmq/amqp091-go/issues/408: a failed handshake never
// reaches StateOpen, so there is nothing to recover and DialConfig must not
// start the recovery watcher, whose close listener would never be released.
func TestDialConfigFailedHandshakeWithRecoveryDoesNotLeak(t *testing.T) {
	tests := []struct {
		name   string
		reject func(srv *server)
	}{
		{
			name: "broker sends connection.close",
			reject: func(srv *server) {
				srv.send(0, &connectionClose{ReplyCode: AccessRefused, ReplyText: "ACCESS_REFUSED - Login was refused"})
				srv.recv(0, &connectionCloseOk{})
			},
		},
		{
			name: "broker drops the socket",
			reject: func(srv *server) {
				srv.S.Close()
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			defer goleak.VerifyNone(t, goleak.IgnoreCurrent())

			rwc, srv := newSession(t)
			defer rwc.Close()

			go func() {
				srv.expectAMQP()
				srv.connectionStart()
				tt.reject(srv)
			}()

			config := defaultConfig()
			config.Recovery = &Recovery{}
			config.Dial = func(network, addr string) (net.Conn, error) {
				return fakeNetConn{rwc}, nil
			}

			c, err := DialConfig("amqp://guest:guest@localhost/", config)
			var amqpErr *Error
			if !errors.As(err, &amqpErr) || amqpErr.Code != AccessRefused {
				t.Fatalf("expected ACCESS_REFUSED, got %v", err)
			}
			if err := c.Close(); err != ErrClosed {
				t.Fatalf("expected ErrClosed from Close() after a failed handshake, got %v", err)
			}
		})
	}
}

func TestDialConfigClosesSocketOnHandshakeError(t *testing.T) {
	rwc, srv := newSession(t)
	t.Cleanup(func() { rwc.Close() })

	go func() {
		srv.expectAMQP()
		// Fail the handshake on the client side with ErrSASL, so the broker keeps
		// the socket open and only DialConfig can close it.
		srv.connectionStartWithMechanisms("KERBEROS NTLM", false)
	}()

	config := defaultConfig()
	config.Dial = func(network, addr string) (net.Conn, error) {
		return fakeNetConn{rwc}, nil
	}

	if _, err := DialConfig("amqp://guest:guest@localhost/", config); err != ErrSASL {
		t.Fatalf("expected ErrSASL, got %v", err)
	}

	closed := make(chan error, 1)
	go func() {
		_, err := srv.S.Read(make([]byte, 1))
		closed <- err
	}()

	select {
	case err := <-closed:
		if err != io.EOF {
			t.Fatalf("expected EOF on the server side, got %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("DialConfig did not close the socket after the handshake failed")
	}
}

func TestOpenShutsDownOnHandshakeEncodeError(t *testing.T) {
	tests := []struct {
		name   string
		server func(srv *server)
		config func(config *Config)
	}{
		{
			name: "connection.start-ok",
			server: func(srv *server) {
				srv.connectionStartWithMechanisms("PLAIN", false)
			},
			config: func(config *Config) {
				config.Locale = strings.Repeat("l", 256)
			},
		},
		{
			name: "connection.open",
			server: func(srv *server) {
				srv.connectionStart()
				srv.connectionTune()
			},
			config: func(config *Config) {
				config.Vhost = strings.Repeat("v", 256)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			defer goleak.VerifyNone(t, goleak.IgnoreCurrent())

			rwc, srv := newSession(t)

			go func() {
				srv.expectAMQP()
				tt.server(srv)
			}()

			config := defaultConfig()
			tt.config(&config)

			if _, err := Open(rwc, config); !errors.As(err, new(frameEncodeError)) {
				t.Fatalf("expected a frame encoding error, got: %v", err)
			}

			closed := make(chan error, 1)
			go func() {
				_, err := srv.S.Read(make([]byte, 1))
				closed <- err
			}()

			select {
			case err := <-closed:
				if err != io.EOF {
					t.Fatalf("expected EOF on the server side, got %v", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("Open did not close the transport after a handshake frame failed to encode")
			}
		})
	}
}

func TestNegotiationEnforcesFrameMinSize(t *testing.T) {
	tests := []struct {
		name             string
		clientFrameSize  int
		serverFrameMax   int
		expectedFrameMin int
	}{
		{
			name:             "client unlimited, server below min",
			clientFrameSize:  0,
			serverFrameMax:   1,
			expectedFrameMin: frameMinSize,
		},
		{
			name:             "client below min, server unlimited",
			clientFrameSize:  2048,
			serverFrameMax:   0,
			expectedFrameMin: frameMinSize,
		},
		{
			name:             "client unlimited, server unlimited",
			clientFrameSize:  0,
			serverFrameMax:   0,
			expectedFrameMin: 0,
		},
		{
			name:             "client and server above min (client smaller)",
			clientFrameSize:  8192,
			serverFrameMax:   16384,
			expectedFrameMin: 8192,
		},
		{
			name:             "client and server above min (server smaller)",
			clientFrameSize:  16384,
			serverFrameMax:   8192,
			expectedFrameMin: 8192,
		},
		{
			name:             "client and server below min",
			clientFrameSize:  1,
			serverFrameMax:   1,
			expectedFrameMin: frameMinSize,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := negotiateFrameSize(tc.clientFrameSize, tc.serverFrameMax)
			if got != tc.expectedFrameMin {
				t.Errorf("negotiateFrameSize(%d, %d) = %d; want %d", tc.clientFrameSize, tc.serverFrameMax, got, tc.expectedFrameMin)
			}
		})
	}
}

func TestTLSConfigFromURIEnforcesMinVersion(t *testing.T) {
	cfg, err := tlsConfigFromURI(URI{
		ServerName: "localhost",
	})
	if err != nil {
		t.Fatalf("failed to create TLS config from URI: %v", err)
	}

	if cfg == nil {
		t.Fatal("expected tls.Config, got nil")
	}

	if cfg.MinVersion != tls.VersionTLS12 {
		t.Fatalf("expected MinVersion TLS 1.2 (%d), got %d", tls.VersionTLS12, cfg.MinVersion)
	}
}

func TestTLSConfigFromURIWithCACertAndClientCerts(t *testing.T) {
	tempDir := t.TempDir()

	caPath := filepath.Join(tempDir, "ca.pem")
	certPath := filepath.Join(tempDir, "client.pem")
	keyPath := filepath.Join(tempDir, "client-key.pem")

	if err := os.WriteFile(caPath, []byte(caCert), 0600); err != nil {
		t.Fatalf("failed to write CA cert: %v", err)
	}
	defer func() { _ = os.Remove(caPath) }()

	if err := os.WriteFile(certPath, []byte(clientCert), 0600); err != nil {
		t.Fatalf("failed to write client cert: %v", err)
	}
	defer func() { _ = os.Remove(certPath) }()

	if err := os.WriteFile(keyPath, []byte(clientKey), 0600); err != nil {
		t.Fatalf("failed to write client key: %v", err)
	}
	defer func() { _ = os.Remove(keyPath) }()

	cfg, err := tlsConfigFromURI(URI{
		CACertFile: caPath,
		CertFile:   certPath,
		KeyFile:    keyPath,
		ServerName: "localhost",
	})
	if err != nil {
		t.Fatalf("failed to create TLS config from URI with CA and client certs: %v", err)
	}

	if cfg == nil {
		t.Fatal("expected tls.Config, got nil")
	}

	if cfg.MinVersion != tls.VersionTLS12 {
		t.Fatalf("expected MinVersion TLS 1.2 (%d), got %d", tls.VersionTLS12, cfg.MinVersion)
	}

	if len(cfg.Certificates) != 1 {
		t.Fatalf("expected 1 certificate, got %d", len(cfg.Certificates))
	}

	if cfg.RootCAs == nil {
		t.Fatal("expected RootCAs to be set, got nil")
	}

	if cfg.ServerName != "localhost" {
		t.Fatalf("expected ServerName localhost, got %q", cfg.ServerName)
	}
}

func TestDialConfigDoesNotMutateCallerProvidedTLSClientConfig(t *testing.T) {
	errDial := errors.New("dial refused")
	tlsConfig := &tls.Config{MinVersion: tls.VersionTLS12}
	config := Config{
		TLSClientConfig: tlsConfig,
		Dial: func(network, addr string) (net.Conn, error) {
			return nil, errDial
		},
	}

	if _, err := DialConfig("amqps://first.example.com/", config); !errors.Is(err, errDial) {
		t.Fatalf("expected the dial error, got: %v", err)
	}

	if tlsConfig.ServerName != "" {
		t.Fatalf("DialConfig set ServerName on the caller-owned tls.Config: %q", tlsConfig.ServerName)
	}
}

func TestDialConfigDoesNotMutateCallerProvidedRecovery(t *testing.T) {
	recovery := &Recovery{}
	config := Config{
		Recovery: recovery,
		Dial: func(network, addr string) (net.Conn, error) {
			client, server := net.Pipe()
			_ = server.Close()
			return client, nil
		},
	}

	if _, err := DialConfig("amqp://localhost/", config); err == nil {
		t.Fatal("expected the handshake to fail on a closed pipe")
	}

	if recovery.ReconnectionConfig != nil || recovery.ConnectionRecovery != nil || recovery.TopologyRecovery != nil {
		t.Fatalf("DialConfig filled in defaults on the caller-owned Recovery: %+v", *recovery)
	}
}

const (
	testQueue1             = "test-queue-1"
	testQueue2             = "test-queue-2"
	testQueue3             = "test-queue-3"
	testExchange1          = "test-exchange-1"
	testExchange2          = "test-exchange-2"
	testExchange3          = "test-exchange-3"
	testExchange4          = "test-exchange-4"
	testExchangeKindDirect = "direct"
	testExchangeKindTopic  = "topic"
	testKey1               = "test-key-1"
	testKey2               = "test-key-2"
	testKey3               = "test-key-3"
	testKeyEb1             = "test-key-eb-1"
	testKeyEb2             = "test-key-eb-2"
	testKeyEb3             = "test-key-eb-3"
	testKeyEb4             = "test-key-eb-4"
)

func compareBinding(b1, b2 BindingConfig) bool {
	return b1.Queue == b2.Queue && b1.Exchange == b2.Exchange && b1.Key == b2.Key
}

func compareExchangeBinding(eb1, eb2 ExchangeBindingConfig) bool {
	return eb1.Source == eb2.Source && eb1.Destination == eb2.Destination && eb1.Key == eb2.Key
}

func TestRecordAndRemoveQueue(t *testing.T) {
	conn := &Connection{
		topologyConfiguration: make(map[uint16]*TopologyConfiguration),
	}
	ch := &Channel{
		connection: conn,
		consumers:  makeConsumers(),
	}
	defer ch.consumers.close()

	ch.consumers.add("ctag1", make(chan Delivery), consumerConfig{Queue: testQueue1})
	ch.consumers.add("ctag2", make(chan Delivery), consumerConfig{Queue: testQueue2})

	qc1 := QueueConfig{ActualName: testQueue1, Durable: true}
	qc2 := QueueConfig{ActualName: testQueue2, AutoDelete: true}

	conn.recordQueue(ch.id, qc1)
	conn.recordQueue(ch.id, qc2)

	config := conn.getTopologyConfiguration(ch.id, false)
	if len(config.Queues) != 2 {
		t.Fatalf("expected 2 queues, got %d", len(config.Queues))
	}
	if q, ok := config.Queues[testQueue1]; !ok || !q.Durable {
		t.Errorf("%s not recorded correctly", testQueue1)
	}
	if q, ok := config.Queues[testQueue2]; !ok || !q.AutoDelete {
		t.Errorf("%s not recorded correctly", testQueue2)
	}

	b1 := BindingConfig{Queue: testQueue1, Exchange: testExchange1, Key: testKey1}
	b2 := BindingConfig{Queue: testQueue2, Exchange: testExchange1, Key: testKey2}
	b3 := BindingConfig{Queue: testQueue1, Exchange: testExchange2, Key: testKey3}

	conn.recordBinding(ch.id, b1)
	conn.recordBinding(ch.id, b2)
	conn.recordBinding(ch.id, b3)

	config = conn.getTopologyConfiguration(ch.id, false)
	if len(config.Bindings) != 3 {
		t.Fatalf("expected 3 bindings, got %d", len(config.Bindings))
	}

	conn.removeQueue(testQueue1)
	ch.consumers.cancelByQueue(testQueue1)

	ch.consumers.Lock()
	_, found1 := ch.consumers.configs["ctag1"]
	_, found2 := ch.consumers.configs["ctag2"]
	ch.consumers.Unlock()

	if found1 {
		t.Error("Expected consumer for removed queue testQueue1 to be cancelled/removed")
	}
	if !found2 {
		t.Error("Expected consumer for remaining queue testQueue2 to still exist")
	}

	config = conn.getTopologyConfiguration(ch.id, false)
	if _, ok := config.Queues[testQueue1]; ok {
		t.Errorf("%s should be deleted from Queues", testQueue1)
	}
	if _, ok := config.Queues[testQueue2]; !ok {
		t.Errorf("%s should not be deleted from Queues", testQueue2)
	}

	if len(config.Bindings) != 1 {
		t.Fatalf("expected 1 remaining binding, got %d", len(config.Bindings))
	}
	if !compareBinding(config.Bindings[0], b2) {
		t.Errorf("expected remaining binding to be %+v, got %+v", b2, config.Bindings[0])
	}

	// Verify that removing a queue from a connection with nil topology is a safe no-op.
	connEmpty := &Connection{}
	connEmpty.removeQueue("any")
}

func TestRecordAndRemoveExchange(t *testing.T) {
	conn := &Connection{
		topologyConfiguration: make(map[uint16]*TopologyConfiguration),
	}

	ec1 := ExchangeConfig{Name: testExchange1, Kind: testExchangeKindDirect}
	ec2 := ExchangeConfig{Name: testExchange2, Kind: testExchangeKindTopic}

	conn.recordExchange(0, ec1)
	conn.recordExchange(0, ec2)

	config := conn.getTopologyConfiguration(0, false)
	if len(config.Exchanges) != 2 {
		t.Fatalf("expected 2 exchanges, got %d", len(config.Exchanges))
	}
	if ex, ok := config.Exchanges[testExchange1]; !ok || ex.Kind != testExchangeKindDirect {
		t.Errorf("%s not recorded correctly", testExchange1)
	}
	if ex, ok := config.Exchanges[testExchange2]; !ok || ex.Kind != testExchangeKindTopic {
		t.Errorf("%s not recorded correctly", testExchange2)
	}

	b1 := BindingConfig{Queue: testQueue1, Exchange: testExchange1, Key: testKey1}
	b2 := BindingConfig{Queue: testQueue2, Exchange: testExchange2, Key: testKey2}
	b3 := BindingConfig{Queue: testQueue3, Exchange: testExchange1, Key: testKey3}

	conn.recordBinding(0, b1)
	conn.recordBinding(0, b2)
	conn.recordBinding(0, b3)

	eb1 := ExchangeBindingConfig{Source: testExchange1, Destination: testExchange2, Key: testKeyEb1}
	eb2 := ExchangeBindingConfig{Source: testExchange2, Destination: testExchange3, Key: testKeyEb2}
	eb3 := ExchangeBindingConfig{Source: testExchange3, Destination: testExchange1, Key: testKeyEb3}
	eb4 := ExchangeBindingConfig{Source: testExchange3, Destination: testExchange4, Key: testKeyEb4}

	conn.recordExchangeBinding(0, eb1)
	conn.recordExchangeBinding(0, eb2)
	conn.recordExchangeBinding(0, eb3)
	conn.recordExchangeBinding(0, eb4)

	conn.removeExchange(testExchange1)

	config = conn.getTopologyConfiguration(0, false)
	if _, ok := config.Exchanges[testExchange1]; ok {
		t.Errorf("%s should be deleted from Exchanges", testExchange1)
	}
	if _, ok := config.Exchanges[testExchange2]; !ok {
		t.Errorf("%s should not be deleted from Exchanges", testExchange2)
	}

	if len(config.Bindings) != 1 {
		t.Fatalf("expected 1 remaining queue binding, got %d", len(config.Bindings))
	}
	if !compareBinding(config.Bindings[0], b2) {
		t.Errorf("expected remaining queue binding to be %+v, got %+v", b2, config.Bindings[0])
	}

	if len(config.ExchangeBindings) != 2 {
		t.Fatalf("expected 2 remaining exchange bindings, got %d", len(config.ExchangeBindings))
	}
	for _, eb := range config.ExchangeBindings {
		if eb.Source == testExchange1 || eb.Destination == testExchange1 {
			t.Errorf("found exchange binding containing %s: %+v", testExchange1, eb)
		}
	}

	// Verify that removing an exchange from a connection with nil topology is a safe no-op.
	connEmpty := &Connection{}
	connEmpty.removeExchange("any")
}

func TestRecordAndRemoveBinding(t *testing.T) {
	conn := &Connection{
		topologyConfiguration: make(map[uint16]*TopologyConfiguration),
	}

	b1 := BindingConfig{Queue: testQueue1, Exchange: testExchange1, Key: testKey1}
	b2 := BindingConfig{Queue: testQueue1, Exchange: testExchange1, Key: testKey2}
	b3 := BindingConfig{Queue: testQueue2, Exchange: testExchange1, Key: testKey1}
	b4 := BindingConfig{Queue: testQueue1, Exchange: testExchange2, Key: testKey1}

	conn.recordBinding(0, b1)
	conn.recordBinding(0, b2)
	conn.recordBinding(0, b3)
	conn.recordBinding(0, b4)

	config := conn.getTopologyConfiguration(0, false)
	if len(config.Bindings) != 4 {
		t.Fatalf("expected 4 bindings, got %d", len(config.Bindings))
	}

	conn.removeBinding(b1)

	config = conn.getTopologyConfiguration(0, false)
	if len(config.Bindings) != 3 {
		t.Fatalf("expected 3 remaining bindings, got %d", len(config.Bindings))
	}

	foundB2, foundB3, foundB4 := false, false, false
	for _, b := range config.Bindings {
		if compareBinding(b, b2) {
			foundB2 = true
		} else if compareBinding(b, b3) {
			foundB3 = true
		} else if compareBinding(b, b4) {
			foundB4 = true
		} else if compareBinding(b, b1) {
			t.Error("b1 was not removed")
		}
	}

	if !foundB2 || !foundB3 || !foundB4 {
		t.Errorf("expected b2, b3, b4 to remain, but some were missing. Active: %+v", config.Bindings)
	}

	// Verify in-place compaction zeroed the vacated slot in the internal slice.
	internalSlice := conn.topologyConfiguration[0].Bindings
	if internalSlice[:cap(internalSlice)][3].Queue != "" {
		t.Error("expected compacted slots in the underlying slice to be zero-valued")
	}

	conn.removeBinding(BindingConfig{Queue: "non-existent", Exchange: "non-existent", Key: "non-existent"})
	config = conn.getTopologyConfiguration(0, false)
	if len(config.Bindings) != 3 {
		t.Fatalf("expected 3 bindings after non-existent unbind, got %d", len(config.Bindings))
	}
}

func TestRecordAndRemoveExchangeBinding(t *testing.T) {
	conn := &Connection{
		topologyConfiguration: make(map[uint16]*TopologyConfiguration),
	}

	eb1 := ExchangeBindingConfig{Source: testExchange1, Destination: testExchange2, Key: testKey1}
	eb2 := ExchangeBindingConfig{Source: testExchange1, Destination: testExchange2, Key: testKey2}
	eb3 := ExchangeBindingConfig{Source: testExchange2, Destination: testExchange3, Key: testKey1}
	eb4 := ExchangeBindingConfig{Source: testExchange1, Destination: testExchange3, Key: testKey1}

	conn.recordExchangeBinding(0, eb1)
	conn.recordExchangeBinding(0, eb2)
	conn.recordExchangeBinding(0, eb3)
	conn.recordExchangeBinding(0, eb4)

	config := conn.getTopologyConfiguration(0, false)
	if len(config.ExchangeBindings) != 4 {
		t.Fatalf("expected 4 exchange bindings, got %d", len(config.ExchangeBindings))
	}

	conn.removeExchangeBinding(eb1)

	config = conn.getTopologyConfiguration(0, false)
	if len(config.ExchangeBindings) != 3 {
		t.Fatalf("expected 3 remaining exchange bindings, got %d", len(config.ExchangeBindings))
	}

	foundEB2, foundEB3, foundEB4 := false, false, false
	for _, eb := range config.ExchangeBindings {
		if compareExchangeBinding(eb, eb2) {
			foundEB2 = true
		} else if compareExchangeBinding(eb, eb3) {
			foundEB3 = true
		} else if compareExchangeBinding(eb, eb4) {
			foundEB4 = true
		} else if compareExchangeBinding(eb, eb1) {
			t.Error("eb1 was not removed")
		}
	}

	if !foundEB2 || !foundEB3 || !foundEB4 {
		t.Errorf("expected eb2, eb3, eb4 to remain, but some were missing. Active: %+v", config.ExchangeBindings)
	}

	// Verify in-place compaction zeroed the vacated slot in the internal slice.
	internalSlice := conn.topologyConfiguration[0].ExchangeBindings
	if internalSlice[:cap(internalSlice)][3].Source != "" {
		t.Error("expected compacted slots in the underlying slice to be zero-valued")
	}

	conn.removeExchangeBinding(ExchangeBindingConfig{Source: "non-existent", Destination: "non-existent", Key: "non-existent"})
	config = conn.getTopologyConfiguration(0, false)
	if len(config.ExchangeBindings) != 3 {
		t.Fatalf("expected 3 exchange bindings after non-existent unbind, got %d", len(config.ExchangeBindings))
	}
}

func TestRecordBindingDeduplication(t *testing.T) {
	conn := &Connection{
		topologyConfiguration: make(map[uint16]*TopologyConfiguration),
	}

	b1 := BindingConfig{Queue: testQueue1, Exchange: testExchange1, Key: testKey1}
	b2 := BindingConfig{Queue: testQueue1, Exchange: testExchange1, Key: testKey1} // duplicate
	b3 := BindingConfig{Queue: testQueue1, Exchange: testExchange1, Key: testKey1, Args: Table{"foo": "bar"}}
	b4 := BindingConfig{Queue: testQueue1, Exchange: testExchange1, Key: testKey1, Args: Table{"foo": "bar"}} // duplicate of b3

	conn.recordBinding(0, b1)
	conn.recordBinding(0, b2)
	conn.recordBinding(0, b3)
	conn.recordBinding(0, b4)

	config := conn.getTopologyConfiguration(0, false)
	if len(config.Bindings) != 2 {
		t.Fatalf("expected 2 unique bindings, got %d", len(config.Bindings))
	}

	eb1 := ExchangeBindingConfig{Source: testExchange1, Destination: testExchange2, Key: testKey1}
	eb2 := ExchangeBindingConfig{Source: testExchange1, Destination: testExchange2, Key: testKey1} // duplicate
	eb3 := ExchangeBindingConfig{Source: testExchange1, Destination: testExchange2, Key: testKey1, Args: Table{"foo": "bar"}}
	eb4 := ExchangeBindingConfig{Source: testExchange1, Destination: testExchange2, Key: testKey1, Args: Table{"foo": "bar"}} // duplicate of eb3

	conn.recordExchangeBinding(0, eb1)
	conn.recordExchangeBinding(0, eb2)
	conn.recordExchangeBinding(0, eb3)
	conn.recordExchangeBinding(0, eb4)

	config = conn.getTopologyConfiguration(0, false)
	if len(config.ExchangeBindings) != 2 {
		t.Fatalf("expected 2 unique exchange bindings, got %d", len(config.ExchangeBindings))
	}
}

// TestRemoveBindingPreservesArgsDistinctBindings verifies that removeBinding and
// removeExchangeBinding use the full (Queue/Source, Exchange/Destination, Key,
// Args) identity that recordBinding uses to deduplicate. Two bindings that share
// the same queue, exchange and key but differ only by Args are distinct and
// simultaneously valid (a headers exchange routes entirely on arguments). Removing
// one must leave the other intact. A removal that ignored Args would purge every
// binding sharing the (Queue, Exchange, Key) tuple, silently dropping topology
// that still exists on the broker and would otherwise be recovered.
func TestRemoveBindingPreservesArgsDistinctBindings(t *testing.T) {
	conn := &Connection{
		topologyConfiguration: make(map[uint16]*TopologyConfiguration),
	}

	// Same Queue/Exchange/Key, different Args -> two distinct bindings.
	b1 := BindingConfig{Queue: testQueue1, Exchange: testExchange1, Key: testKey1, Args: Table{"x-match": "all", "type": "a"}}
	b2 := BindingConfig{Queue: testQueue1, Exchange: testExchange1, Key: testKey1, Args: Table{"x-match": "all", "type": "b"}}

	conn.recordBinding(0, b1)
	conn.recordBinding(0, b2)

	if got := len(conn.getTopologyConfiguration(0, false).Bindings); got != 2 {
		t.Fatalf("setup: expected 2 distinct bindings recorded, got %d", got)
	}

	conn.removeBinding(b1)

	remaining := conn.getTopologyConfiguration(0, false).Bindings
	if len(remaining) != 1 {
		t.Fatalf("expected 1 surviving binding after removing b1, got %d: %+v", len(remaining), remaining)
	}
	if !reflect.DeepEqual(remaining[0].Args, b2.Args) {
		t.Errorf("expected the surviving binding to be b2 (Args=%v), got Args=%v", b2.Args, remaining[0].Args)
	}

	// Same identity check for exchange-to-exchange bindings.
	eb1 := ExchangeBindingConfig{Source: testExchange1, Destination: testExchange2, Key: testKey1, Args: Table{"x-match": "all", "type": "a"}}
	eb2 := ExchangeBindingConfig{Source: testExchange1, Destination: testExchange2, Key: testKey1, Args: Table{"x-match": "all", "type": "b"}}

	conn.recordExchangeBinding(0, eb1)
	conn.recordExchangeBinding(0, eb2)

	if got := len(conn.getTopologyConfiguration(0, false).ExchangeBindings); got != 2 {
		t.Fatalf("setup: expected 2 distinct exchange bindings recorded, got %d", got)
	}

	conn.removeExchangeBinding(eb1)

	remainingEx := conn.getTopologyConfiguration(0, false).ExchangeBindings
	if len(remainingEx) != 1 {
		t.Fatalf("expected 1 surviving exchange binding after removing eb1, got %d: %+v", len(remainingEx), remainingEx)
	}
	if !reflect.DeepEqual(remainingEx[0].Args, eb2.Args) {
		t.Errorf("expected the surviving exchange binding to be eb2 (Args=%v), got Args=%v", eb2.Args, remainingEx[0].Args)
	}
}

// TestRemoveBindingDuplicateArgsDeduplication verifies that two bindings that are
// fully identical — including Args — are stored as a single entry, and that
// removing that binding leaves nothing behind. This is the counterpart to
// TestRemoveBindingPreservesArgsDistinctBindings: where that test confirms
// Args-distinct bindings survive removal of one, this test confirms
// Args-identical bindings are deduplicated on record so the remove path sees
// exactly one entry.
func TestRemoveBindingDuplicateArgsDeduplication(t *testing.T) {
	conn := &Connection{
		topologyConfiguration: make(map[uint16]*TopologyConfiguration),
	}

	args := Table{"x-match": "all", "type": "a"}
	b := BindingConfig{Queue: testQueue1, Exchange: testExchange1, Key: testKey1, Args: args}
	bDup := BindingConfig{Queue: testQueue1, Exchange: testExchange1, Key: testKey1, Args: args}

	conn.recordBinding(1, b)
	conn.recordBinding(1, bDup)

	if got := len(conn.getTopologyConfiguration(1, false).Bindings); got != 1 {
		t.Fatalf("expected 1 binding after recording duplicates, got %d", got)
	}

	conn.removeBinding(b)

	if got := len(conn.getTopologyConfiguration(1, false).Bindings); got != 0 {
		t.Fatalf("expected 0 bindings after removing the sole deduplicated entry, got %d", got)
	}

	// Same check for exchange-to-exchange bindings.
	eb := ExchangeBindingConfig{Source: testExchange1, Destination: testExchange2, Key: testKey1, Args: args}
	ebDup := ExchangeBindingConfig{Source: testExchange1, Destination: testExchange2, Key: testKey1, Args: args}

	conn.recordExchangeBinding(1, eb)
	conn.recordExchangeBinding(1, ebDup)

	if got := len(conn.getTopologyConfiguration(1, false).ExchangeBindings); got != 1 {
		t.Fatalf("expected 1 exchange binding after recording duplicates, got %d", got)
	}

	conn.removeExchangeBinding(eb)

	if got := len(conn.getTopologyConfiguration(1, false).ExchangeBindings); got != 0 {
		t.Fatalf("expected 0 exchange bindings after removing the sole deduplicated entry, got %d", got)
	}
}

// TestGetTopologyConfigurationGlobalMergePreservesArgsDistinctBindings verifies the
// global (connection-wide) merge keeps Args-distinct bindings separate. Two
// bindings on different channels that share (Queue, Exchange, Key) but differ by
// Args must both appear in the merged view rather than collapsing to one.
func TestGetTopologyConfigurationGlobalMergePreservesArgsDistinctBindings(t *testing.T) {
	conn := &Connection{
		topologyConfiguration: make(map[uint16]*TopologyConfiguration),
	}

	conn.recordBinding(1, BindingConfig{Queue: testQueue1, Exchange: testExchange1, Key: testKey1, Args: Table{"type": "a"}})
	conn.recordBinding(2, BindingConfig{Queue: testQueue1, Exchange: testExchange1, Key: testKey1, Args: Table{"type": "b"}})

	merged := conn.getTopologyConfiguration(1, true)
	if len(merged.Bindings) != 2 {
		t.Fatalf("expected 2 Args-distinct bindings in merged view, got %d: %+v", len(merged.Bindings), merged.Bindings)
	}

	conn.recordExchangeBinding(1, ExchangeBindingConfig{Source: testExchange1, Destination: testExchange2, Key: testKey1, Args: Table{"type": "a"}})
	conn.recordExchangeBinding(2, ExchangeBindingConfig{Source: testExchange1, Destination: testExchange2, Key: testKey1, Args: Table{"type": "b"}})

	merged = conn.getTopologyConfiguration(1, true)
	if len(merged.ExchangeBindings) != 2 {
		t.Fatalf("expected 2 Args-distinct exchange bindings in merged view, got %d: %+v", len(merged.ExchangeBindings), merged.ExchangeBindings)
	}
}

// TestGetTopologyConfigurationGlobalMergeDeduplicatesArgsIdenticalBindings verifies
// that the global merge collapses bindings that are fully identical — including
// Args — even when they were recorded on different channels. This is the
// counterpart to TestGetTopologyConfigurationGlobalMergePreservesArgsDistinctBindings:
// where that test confirms Args-distinct bindings both survive the merge, this
// test confirms Args-identical bindings are collapsed to a single entry.
func TestGetTopologyConfigurationGlobalMergeDeduplicatesArgsIdenticalBindings(t *testing.T) {
	conn := &Connection{
		topologyConfiguration: make(map[uint16]*TopologyConfiguration),
	}

	args := Table{"x-match": "all", "type": "a"}
	b := BindingConfig{Queue: testQueue1, Exchange: testExchange1, Key: testKey1, Args: args}

	// Same binding with identical Args recorded on two different channels.
	conn.recordBinding(1, b)
	conn.recordBinding(2, b)

	merged := conn.getTopologyConfiguration(1, true)
	if len(merged.Bindings) != 1 {
		t.Fatalf("expected 1 deduplicated binding in global view, got %d: %+v", len(merged.Bindings), merged.Bindings)
	}
	if !reflect.DeepEqual(merged.Bindings[0].Args, args) {
		t.Errorf("surviving binding has wrong Args: got %v, want %v", merged.Bindings[0].Args, args)
	}

	// Same check for exchange-to-exchange bindings.
	eb := ExchangeBindingConfig{Source: testExchange1, Destination: testExchange2, Key: testKey1, Args: args}

	conn.recordExchangeBinding(1, eb)
	conn.recordExchangeBinding(2, eb)

	merged = conn.getTopologyConfiguration(1, true)
	if len(merged.ExchangeBindings) != 1 {
		t.Fatalf("expected 1 deduplicated exchange binding in global view, got %d: %+v", len(merged.ExchangeBindings), merged.ExchangeBindings)
	}
	if !reflect.DeepEqual(merged.ExchangeBindings[0].Args, args) {
		t.Errorf("surviving exchange binding has wrong Args: got %v, want %v", merged.ExchangeBindings[0].Args, args)
	}
}

// --- getTopologyConfiguration tests ---

func isEmptyTopology(config TopologyConfiguration) bool {
	return len(config.Exchanges) == 0 && len(config.Queues) == 0 &&
		len(config.Bindings) == 0 && len(config.ExchangeBindings) == 0 && config.Qos == nil
}

func TestGetTopologyConfigurationNilMap(t *testing.T) {
	conn := &Connection{} // topologyConfiguration is nil
	if !isEmptyTopology(conn.getTopologyConfiguration(1, false)) {
		t.Errorf("expected empty topology for nil map (local)")
	}
	if !isEmptyTopology(conn.getTopologyConfiguration(1, true)) {
		t.Errorf("expected empty topology for nil map (global)")
	}
}

func TestGetTopologyConfigurationChannelLocalUnknownChannel(t *testing.T) {
	conn := &Connection{
		topologyConfiguration: make(map[uint16]*TopologyConfiguration),
	}
	if !isEmptyTopology(conn.getTopologyConfiguration(99, false)) {
		t.Errorf("expected empty topology for unknown channel")
	}
}

func TestGetTopologyConfigurationChannelLocalView(t *testing.T) {
	conn := &Connection{
		topologyConfiguration: make(map[uint16]*TopologyConfiguration),
	}

	conn.recordExchange(1, ExchangeConfig{Name: testExchange1, Kind: testExchangeKindDirect})
	conn.recordQueue(1, QueueConfig{ActualName: testQueue1, Durable: true})
	conn.recordBinding(1, BindingConfig{Queue: testQueue1, Exchange: testExchange1, Key: testKey1})

	conn.recordExchange(2, ExchangeConfig{Name: testExchange2, Kind: testExchangeKindTopic})
	conn.recordQueue(2, QueueConfig{ActualName: testQueue2})

	config := conn.getTopologyConfiguration(1, false)
	if len(config.Exchanges) != 1 {
		t.Fatalf("expected 1 exchange on channel 1, got %d", len(config.Exchanges))
	}
	if _, ok := config.Exchanges[testExchange1]; !ok {
		t.Errorf("expected %s on channel 1", testExchange1)
	}
	if _, ok := config.Exchanges[testExchange2]; ok {
		t.Errorf("did not expect %s on channel 1", testExchange2)
	}
	if len(config.Queues) != 1 {
		t.Fatalf("expected 1 queue on channel 1, got %d", len(config.Queues))
	}
	if len(config.Bindings) != 1 {
		t.Fatalf("expected 1 binding on channel 1, got %d", len(config.Bindings))
	}
}

func TestGetTopologyConfigurationGlobalMerge(t *testing.T) {
	conn := &Connection{
		topologyConfiguration: make(map[uint16]*TopologyConfiguration),
	}

	conn.recordExchange(1, ExchangeConfig{Name: testExchange1, Kind: testExchangeKindDirect})
	conn.recordQueue(1, QueueConfig{ActualName: testQueue1, Durable: true})
	conn.recordBinding(1, BindingConfig{Queue: testQueue1, Exchange: testExchange1, Key: testKey1})

	conn.recordExchange(2, ExchangeConfig{Name: testExchange2, Kind: testExchangeKindTopic})
	conn.recordQueue(2, QueueConfig{ActualName: testQueue2})
	conn.recordBinding(2, BindingConfig{Queue: testQueue2, Exchange: testExchange2, Key: testKey2})

	config := conn.getTopologyConfiguration(1, true)
	if len(config.Exchanges) != 2 {
		t.Fatalf("expected 2 exchanges in global view, got %d", len(config.Exchanges))
	}
	if len(config.Queues) != 2 {
		t.Fatalf("expected 2 queues in global view, got %d", len(config.Queues))
	}
	if len(config.Bindings) != 2 {
		t.Fatalf("expected 2 bindings in global view, got %d", len(config.Bindings))
	}
}

func TestGetTopologyConfigurationGlobalDeduplicatesBindings(t *testing.T) {
	conn := &Connection{
		topologyConfiguration: make(map[uint16]*TopologyConfiguration),
	}

	// Same binding recorded on two different channels.
	b := BindingConfig{Queue: testQueue1, Exchange: testExchange1, Key: testKey1}
	conn.recordBinding(1, b)
	conn.recordBinding(2, b)

	eb := ExchangeBindingConfig{Source: testExchange1, Destination: testExchange2, Key: testKey1}
	conn.recordExchangeBinding(1, eb)
	conn.recordExchangeBinding(2, eb)

	config := conn.getTopologyConfiguration(1, true)
	if len(config.Bindings) != 1 {
		t.Fatalf("expected 1 deduplicated binding in global view, got %d", len(config.Bindings))
	}
	if len(config.ExchangeBindings) != 1 {
		t.Fatalf("expected 1 deduplicated exchange binding in global view, got %d", len(config.ExchangeBindings))
	}
}

func TestTopologyConfigurationReturnsChannelQoS(t *testing.T) {
	conn := &Connection{
		topologyConfiguration: make(map[uint16]*TopologyConfiguration),
	}
	ch := &Channel{connection: conn, id: 1}
	ch.qosConfig.Store(&QosConfig{PrefetchCount: 10})

	for _, global := range []bool{false, true} {
		if qos := ch.TopologyConfiguration(global).Qos; qos == nil || qos.PrefetchCount != 10 {
			t.Errorf("global=%v: expected QoS prefetch=10, got %+v", global, qos)
		}
	}

	ch.TopologyConfiguration(false).Qos.PrefetchCount = 99
	if got := ch.QosConfig().PrefetchCount; got != 10 {
		t.Errorf("modifying the returned QoS changed the channel's QoS to %d", got)
	}
}

func TestTopologyConfigurationQoSNotSet(t *testing.T) {
	conn := &Connection{
		topologyConfiguration: make(map[uint16]*TopologyConfiguration),
	}
	ch := &Channel{connection: conn, id: 1}
	if qos := ch.TopologyConfiguration(false).Qos; qos != nil {
		t.Errorf("expected nil QoS for a channel without Qos, got %+v", qos)
	}
}

func TestQosConfigReturnsCopy(t *testing.T) {
	ch := &Channel{}
	if qos := ch.QosConfig(); qos != nil {
		t.Errorf("expected nil QoS for a channel without Qos, got %+v", qos)
	}

	ch.qosConfig.Store(&QosConfig{PrefetchCount: 10})
	qos := ch.QosConfig()
	if qos == nil || qos.PrefetchCount != 10 {
		t.Fatalf("expected QoS prefetch=10, got %+v", qos)
	}

	qos.PrefetchCount = 99
	if got := ch.QosConfig().PrefetchCount; got != 10 {
		t.Errorf("modifying the returned QoS changed the channel's QoS to %d", got)
	}
}

func TestGetTopologyConfigurationReturnIsSnapshot(t *testing.T) {
	conn := &Connection{
		topologyConfiguration: make(map[uint16]*TopologyConfiguration),
	}
	conn.recordExchange(1, ExchangeConfig{Name: testExchange1, Kind: testExchangeKindDirect})

	config := conn.getTopologyConfiguration(1, false)
	// Mutate the returned snapshot; the stored topology must not change.
	config.Exchanges[testExchange2] = ExchangeConfig{Name: testExchange2}

	stored := conn.getTopologyConfiguration(1, false)
	if _, ok := stored.Exchanges[testExchange2]; ok {
		t.Error("mutating returned snapshot should not affect stored topology")
	}
}

// --- filterTransientTopology tests ---

func TestFilterTransientTopologyAllDurable(t *testing.T) {
	exchanges := map[string]ExchangeConfig{
		testExchange1: {Name: testExchange1, AutoDelete: false},
	}
	queues := map[string]QueueConfig{
		testQueue1: {ActualName: testQueue1, AutoDelete: false, Exclusive: false},
	}
	bindings := []BindingConfig{
		{Queue: testQueue1, Exchange: testExchange1, Key: testKey1},
	}
	exchangeBindings := []ExchangeBindingConfig{
		{Source: testExchange1, Destination: testExchange2, Key: testKey1},
	}

	config := &TopologyConfiguration{Exchanges: exchanges, Queues: queues, Bindings: bindings, ExchangeBindings: exchangeBindings}
	filterTransientTopology(config, map[string]bool{}, map[string]bool{})
	fEx, fQ, fB, fEB := config.Exchanges, config.Queues, config.Bindings, config.ExchangeBindings
	if len(fEx) != 0 {
		t.Errorf("expected 0 filtered exchanges (all durable), got %d", len(fEx))
	}
	if len(fQ) != 0 {
		t.Errorf("expected 0 filtered queues (all durable), got %d", len(fQ))
	}
	if len(fB) != 0 {
		t.Errorf("expected 0 filtered bindings, got %d", len(fB))
	}
	if len(fEB) != 0 {
		t.Errorf("expected 0 filtered exchange bindings, got %d", len(fEB))
	}
}

func TestFilterTransientTopologyAutoDeleteExchange(t *testing.T) {
	exchanges := map[string]ExchangeConfig{
		testExchange1: {Name: testExchange1, AutoDelete: true},
		testExchange2: {Name: testExchange2, AutoDelete: false},
	}

	config := &TopologyConfiguration{Exchanges: exchanges}
	filterTransientTopology(config, map[string]bool{}, map[string]bool{})
	fEx := config.Exchanges
	if len(fEx) != 1 {
		t.Fatalf("expected 1 auto-delete exchange, got %d", len(fEx))
	}
	if _, ok := fEx[testExchange1]; !ok {
		t.Errorf("expected %s (auto-delete) to be retained", testExchange1)
	}
}

func TestFilterTransientTopologyExclusiveAndAutoDeleteQueues(t *testing.T) {
	queues := map[string]QueueConfig{
		testQueue1: {ActualName: testQueue1, Exclusive: true},
		testQueue2: {ActualName: testQueue2, AutoDelete: true},
		testQueue3: {ActualName: testQueue3, Durable: true},
	}

	config := &TopologyConfiguration{Queues: queues}
	filterTransientTopology(config, map[string]bool{}, map[string]bool{})
	fQ := config.Queues
	if len(fQ) != 2 {
		t.Fatalf("expected 2 transient queues, got %d", len(fQ))
	}
	if _, ok := fQ[testQueue1]; !ok {
		t.Errorf("expected exclusive %s to be retained", testQueue1)
	}
	if _, ok := fQ[testQueue2]; !ok {
		t.Errorf("expected auto-delete %s to be retained", testQueue2)
	}
	if _, ok := fQ[testQueue3]; ok {
		t.Errorf("expected durable %s to be filtered out", testQueue3)
	}
}

func TestFilterTransientTopologyBindingsRetainedByTransientQueueOrExchange(t *testing.T) {
	bindings := []BindingConfig{
		// retained: queue is transient
		{Queue: testQueue1, Exchange: testExchange1, Key: testKey1},
		// retained: exchange is transient
		{Queue: testQueue2, Exchange: testExchange2, Key: testKey2},
		// dropped: both are durable
		{Queue: testQueue3, Exchange: testExchange3, Key: testKey3},
	}

	globalTransientQueues := map[string]bool{testQueue1: true}
	globalTransientExchanges := map[string]bool{testExchange2: true}

	config := &TopologyConfiguration{Bindings: bindings}
	filterTransientTopology(config, globalTransientQueues, globalTransientExchanges)
	fB := config.Bindings
	if len(fB) != 2 {
		t.Fatalf("expected 2 retained bindings, got %d: %+v", len(fB), fB)
	}
	for _, b := range fB {
		if b.Queue == testQueue3 && b.Exchange == testExchange3 {
			t.Errorf("binding between two durable entities should have been filtered: %+v", b)
		}
	}
}

func TestFilterTransientTopologyExchangeBindingsRetainedByTransientSourceOrDest(t *testing.T) {
	exchangeBindings := []ExchangeBindingConfig{
		// retained: source is transient
		{Source: testExchange1, Destination: testExchange2, Key: testKeyEb1},
		// retained: destination is transient
		{Source: testExchange3, Destination: testExchange4, Key: testKeyEb2},
		// dropped: both are durable
		{Source: testExchange2, Destination: testExchange3, Key: testKeyEb3},
	}

	globalTransientExchanges := map[string]bool{testExchange1: true, testExchange4: true}

	config := &TopologyConfiguration{ExchangeBindings: exchangeBindings}
	filterTransientTopology(config, map[string]bool{}, globalTransientExchanges)
	fEB := config.ExchangeBindings
	if len(fEB) != 2 {
		t.Fatalf("expected 2 retained exchange bindings, got %d: %+v", len(fEB), fEB)
	}
	for _, eb := range fEB {
		if eb.Source == testExchange2 && eb.Destination == testExchange3 {
			t.Errorf("exchange binding between two durable exchanges should have been filtered: %+v", eb)
		}
	}
}

func TestFilterTransientTopologyMixedScenario(t *testing.T) {
	exchanges := map[string]ExchangeConfig{
		testExchange1: {Name: testExchange1, AutoDelete: true},
		testExchange2: {Name: testExchange2, AutoDelete: false},
	}
	queues := map[string]QueueConfig{
		testQueue1: {ActualName: testQueue1, Exclusive: true},
		testQueue2: {ActualName: testQueue2, Durable: true},
	}
	bindings := []BindingConfig{
		{Queue: testQueue1, Exchange: testExchange2, Key: testKey1}, // retained: queue is transient
		{Queue: testQueue2, Exchange: testExchange1, Key: testKey2}, // retained: exchange is transient
		{Queue: testQueue2, Exchange: testExchange2, Key: testKey3}, // dropped
	}
	exchangeBindings := []ExchangeBindingConfig{
		{Source: testExchange1, Destination: testExchange2, Key: testKeyEb1}, // retained: source transient
		{Source: testExchange2, Destination: testExchange2, Key: testKeyEb2}, // dropped
	}

	globalTransientQueues := map[string]bool{testQueue1: true}
	globalTransientExchanges := map[string]bool{testExchange1: true}

	config := &TopologyConfiguration{Exchanges: exchanges, Queues: queues, Bindings: bindings, ExchangeBindings: exchangeBindings}
	filterTransientTopology(config, globalTransientQueues, globalTransientExchanges)
	fEx, fQ, fB, fEB := config.Exchanges, config.Queues, config.Bindings, config.ExchangeBindings

	if len(fEx) != 1 {
		t.Fatalf("expected 1 filtered exchange, got %d", len(fEx))
	}
	if _, ok := fEx[testExchange1]; !ok {
		t.Errorf("expected auto-delete %s to be retained", testExchange1)
	}

	if len(fQ) != 1 {
		t.Fatalf("expected 1 filtered queue, got %d", len(fQ))
	}
	if _, ok := fQ[testQueue1]; !ok {
		t.Errorf("expected exclusive %s to be retained", testQueue1)
	}

	if len(fB) != 2 {
		t.Fatalf("expected 2 filtered bindings, got %d: %+v", len(fB), fB)
	}

	if len(fEB) != 1 {
		t.Fatalf("expected 1 filtered exchange binding, got %d: %+v", len(fEB), fEB)
	}
}

// TestConnectionCallPrefersShutdownReasonOverClosedRPC guards the select in
// Connection.call. Once the reader has exited, rpc is closed and the shutdown
// reason sits buffered in errors, so both cases are ready and select picks one
// at random. call must report the shutdown reason (or ErrClosed when there is
// none) instead of ErrCommandInvalid for the nil message read from the closed
// rpc channel; that reason is what open() surfaces when the broker rejects a
// handshake step with a connection.close.
func TestConnectionCallPrefersShutdownReasonOverClosedRPC(t *testing.T) {
	t.Parallel()

	want := newError(NotAllowed, "NOT_ALLOWED - connection refused for user 'guest': user connection limit (1) is reached")

	// Repeat enough times that select is certain to pick the closed rpc case
	// at least once; the assertion must hold on every iteration.
	for i := 0; i < 200; i++ {
		c := &Connection{errors: make(chan *Error, 1), rpc: make(chan message)}
		c.errors <- want
		close(c.errors)
		close(c.rpc)

		if err := c.call(nil, &connectionOpenOk{}); err != want {
			t.Fatalf("iteration %d: expected shutdown reason %v, got %v", i, want, err)
		}
	}

	for i := 0; i < 200; i++ {
		c := &Connection{errors: make(chan *Error, 1), rpc: make(chan message)}
		close(c.errors)
		close(c.rpc)

		if err := c.call(nil, &connectionOpenOk{}); err != ErrClosed {
			t.Fatalf("iteration %d: expected ErrClosed, got %v", i, err)
		}
	}
}

// TestDialTLSConfigFailureDoesNotDial verifies that an error building the TLS
// config from the URI is returned before any TCP connection is opened.
func TestDialTLSConfigFailureDoesNotDial(t *testing.T) {
	dir := t.TempDir()
	missing := filepath.Join(dir, "missing.pem")
	empty := filepath.Join(dir, "empty.pem")
	garbage := filepath.Join(dir, "garbage.pem")
	for path, content := range map[string]string{empty: "", garbage: "not a certificate"} {
		if err := os.WriteFile(path, []byte(content), 0600); err != nil {
			t.Fatalf("failed to write %s: %v", path, err)
		}
	}

	for name, tc := range map[string]struct {
		query   string
		path    string
		pathErr bool
	}{
		"cacertfile-missing": {"cacertfile=" + url.QueryEscape(missing), missing, true},
		"cacertfile-empty":   {"cacertfile=" + url.QueryEscape(empty), empty, false},
		"cacertfile-garbage": {"cacertfile=" + url.QueryEscape(garbage), garbage, false},
		"client-keypair":     {"certfile=" + url.QueryEscape(missing) + "&keyfile=" + url.QueryEscape(missing), missing, true},
	} {
		t.Run(name, func(t *testing.T) {
			dialed := false
			_, err := DialConfig("amqps://127.0.0.1:5671/?"+tc.query, Config{
				Dial: func(network, addr string) (net.Conn, error) {
					dialed = true
					return nil, errors.New("unexpected dial")
				},
			})
			if err == nil || !strings.Contains(err.Error(), tc.path) {
				t.Fatalf("expected an error naming %s, got %v", tc.path, err)
			}
			var pathErr *os.PathError
			if tc.pathErr && (!errors.As(err, &pathErr) || pathErr.Path != tc.path) {
				t.Fatalf("expected *os.PathError for %s, got %v", tc.path, err)
			}
			if dialed {
				t.Fatal("dialer was called although TLS configuration failed")
			}
		})
	}
}

// A failed handshake must not lower the channel limit for the next attempt.
func TestReconnectRenegotiatesChannelMax(t *testing.T) {
	first, initial := newSession(t)
	second, rejected := newSession(t)
	third, healthy := newSession(t)
	negotiated := make(chan uint16, 1)
	sockets := []io.ReadWriteCloser{first, second, third}
	for _, socket := range sockets {
		socket := socket
		t.Cleanup(func() { socket.Close() })
	}
	go initial.connectionOpen()
	go func() {
		rejected.expectAMQP()
		rejected.connectionStart()
		rejected.send(0, &connectionTune{ChannelMax: 1, FrameMax: 20000, Heartbeat: 10})
		rejected.recv(0, &rejected.tune)
		rejected.recv(0, &connectionOpen{})
		rejected.send(0, &connectionClose{ReplyCode: 530, ReplyText: "connection limit reached"})
		rejected.recv(0, &connectionCloseOk{})
	}()
	go func() {
		healthy.connectionOpen()
		negotiated <- healthy.tune.ChannelMax
		healthy.connectionClose()
	}()
	conn, err := DialConfig("amqp://localhost/", Config{
		ChannelMax: 8,
		Recovery:   &Recovery{ReconnectionConfig: &ReconnectionConfig{MaxRetryCount: 2, RetryInterval: time.Millisecond}},
		Dial: func(_, _ string) (net.Conn, error) {
			if len(sockets) == 0 {
				return nil, io.EOF
			}
			socket := sockets[0]
			sockets = sockets[1:]
			return fakeNetConn{socket}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	states := make(chan *StateChanged, 4)
	conn.NotifyStateChange(states)
	initial.S.Close()
	timeout := time.After(5 * time.Second)
	for {
		select {
		case change := <-states:
			if change == nil || change.To == StateClosed {
				t.Fatalf("recovery failed: %v", change)
			}
			if change.To == StateOpen {
				if got := <-negotiated; got != 8 {
					t.Errorf("recovered channel_max = %d, want 8", got)
				}
				if err := conn.Close(); err != nil {
					t.Fatal(err)
				}
				return
			}
		case <-timeout:
			t.Fatal("timed out waiting for recovery")
		}
	}
}
