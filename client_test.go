// Copyright (c) 2021 VMware, Inc. or its affiliates. All Rights Reserved.
// Copyright (c) 2012-2021, Sean Treadway, SoundCloud Ltd.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package amqp091

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

type server struct {
	*testing.T
	r reader             // framer <- client
	w writer             // framer -> client
	S io.ReadWriteCloser // Server IO
	C io.ReadWriteCloser // Client IO

	// captured client frames
	start connectionStartOk
	tune  connectionTuneOk
}

var (
	defaultLogin    = "guest"
	defaultPassword = "guest"
)

func defaultConfigWithAuth(auth Authentication) Config {
	return Config{
		SASL:   []Authentication{auth},
		Vhost:  "/",
		Locale: defaultLocale,
	}
}

func defaultConfig() Config {
	// Use new instance of PlainAuth as password is zeroed out after successful open-ok
	return defaultConfigWithAuth(&PlainAuth{Username: defaultLogin, Password: defaultPassword})
}

func amqplainConfig() Config {
	// Use new instance of AMQPlainAuth as password is zeroed out after successful open-ok
	return defaultConfigWithAuth(&AMQPlainAuth{Username: defaultLogin, Password: defaultPassword})
}

func newServer(t *testing.T, serverIO, clientIO io.ReadWriteCloser) *server {
	t.Helper()

	return &server{
		T: t,
		r: reader{r: serverIO},
		w: writer{serverIO},
		S: serverIO,
		C: clientIO,
	}
}

func newSession(t *testing.T) (io.ReadWriteCloser, *server) {
	t.Helper()

	rs, wc := io.Pipe()
	rc, ws := io.Pipe()

	rws := &logIO{t, "server", pipe{rs, ws}}
	rwc := &logIO{t, "client", pipe{rc, wc}}

	return rwc, newServer(t, rws, rwc)
}

func (t *server) expectBytes(b []byte) {
	in := make([]byte, len(b))
	if _, err := io.ReadFull(t.S, in); err != nil {
		t.Fatalf("io error expecting bytes: %v", err)
	}

	if !bytes.Equal(b, in) {
		t.Fatalf("failed bytes: expected: %s got: %s", string(b), string(in))
	}
}

func (t *server) send(channel int, m message) {
	defer time.AfterFunc(time.Second, func() { t.Fatalf("send deadlock") }).Stop()

	if msg, ok := m.(messageWithContent); ok {
		props, body := msg.getContent()
		class, _ := msg.id()
		if err := t.w.WriteFrame(&methodFrame{
			ChannelId: uint16(channel),
			Method:    msg,
		}); err != nil {
			t.Fatalf("WriteFrame error: %v", err)
		}
		if err := t.w.WriteFrame(&headerFrame{
			ChannelId:  uint16(channel),
			ClassId:    class,
			Size:       uint64(len(body)),
			Properties: props,
		}); err != nil {
			t.Fatalf("WriteFrame error: %v", err)
		}
		if err := t.w.WriteFrame(&bodyFrame{
			ChannelId: uint16(channel),
			Body:      body,
		}); err != nil {
			t.Fatalf("WriteFrame error: %v", err)
		}
	} else {
		if err := t.w.WriteFrame(&methodFrame{
			ChannelId: uint16(channel),
			Method:    m,
		}); err != nil {
			t.Fatalf("WriteFrame error: %v", err)
		}
	}
}

// drops all but method frames expected on the given channel
func (t *server) recv(channel int, m message) message {
	defer time.AfterFunc(time.Second, func() { t.Fatalf("recv deadlock") }).Stop()

	var remaining int
	var header *headerFrame
	var body []byte

	for {
		frame, err := t.r.ReadFrame()
		if err != nil {
			t.Fatalf("frame err, read: %s", err)
		}

		if frame.channel() != uint16(channel) {
			t.Fatalf("expected frame on channel %d, got channel %d", channel, frame.channel())
		}

		switch f := frame.(type) {
		case *heartbeatFrame:
			// drop

		case *headerFrame:
			// start content state
			header = f
			remaining = int(header.Size)
			if remaining == 0 {
				m.(messageWithContent).setContent(header.Properties, nil)
				return m
			}

		case *bodyFrame:
			// continue until terminated
			body = append(body, f.Body...)
			remaining -= len(f.Body)
			if remaining <= 0 {
				m.(messageWithContent).setContent(header.Properties, body)
				return m
			}

		case *methodFrame:
			if reflect.TypeOf(m) == reflect.TypeOf(f.Method) {
				wantv := reflect.ValueOf(m).Elem()
				havev := reflect.ValueOf(f.Method).Elem()
				wantv.Set(havev)
				if _, ok := m.(messageWithContent); !ok {
					return m
				}
			} else {
				t.Fatalf("expected method type: %T, got: %T", m, f.Method)
			}

		default:
			t.Fatalf("unexpected frame: %+v", f)
		}
	}
}

func (t *server) expectAMQP() {
	t.expectBytes([]byte{'A', 'M', 'Q', 'P', 0, 0, 9, 1})
}

func (t *server) connectionStartWithMechanisms(mechs string, recv bool) {
	t.send(0, &connectionStart{
		VersionMajor: 0,
		VersionMinor: 9,
		Mechanisms:   mechs,
		Locales:      defaultLocale,
	})

	if recv {
		t.recv(0, &t.start)
	}
}

func (t *server) connectionStart() {
	t.connectionStartWithMechanisms("PLAIN", true)
}

func (t *server) connectionTune() {
	t.send(0, &connectionTune{
		ChannelMax: 11,
		FrameMax:   20000,
		Heartbeat:  10,
	})

	t.recv(0, &t.tune)
}

func (t *server) connectionOpen() {
	t.expectAMQP()
	t.connectionStart()
	t.connectionTune()

	t.recv(0, &connectionOpen{})
	t.send(0, &connectionOpenOk{})
}

func (t *server) connectionClose() {
	t.recv(0, &connectionClose{})
	t.send(0, &connectionCloseOk{})
}

func (t *server) channelOpen(id int) {
	t.recv(id, &channelOpen{})
	t.send(id, &channelOpenOk{})
}

func TestDefaultClientProperties(t *testing.T) {
	rwc, srv := newSession(t)
	t.Cleanup(func() { rwc.Close() })

	go func() {
		srv.connectionOpen()
	}()

	if c, err := Open(rwc, defaultConfig()); err != nil {
		t.Fatalf("could not create connection: %v (%s)", c, err)
	}

	if want, got := defaultProduct, srv.start.ClientProperties["product"]; want != got {
		t.Errorf("expected product %s got: %s", want, got)
	}

	if want, got := buildVersion, srv.start.ClientProperties["version"]; want != got {
		t.Errorf("expected version %s got: %s", want, got)
	}

	if want, got := defaultLocale, srv.start.Locale; want != got {
		t.Errorf("expected locale %s got: %s", want, got)
	}
}

func TestCustomClientProperties(t *testing.T) {
	rwc, srv := newSession(t)
	t.Cleanup(func() { rwc.Close() })

	config := defaultConfig()
	config.Properties = Table{
		"product": "foo",
		"version": "1.0",
	}

	go func() {
		srv.connectionOpen()
	}()

	if c, err := Open(rwc, config); err != nil {
		t.Fatalf("could not create connection: %v (%s)", c, err)
	}

	if want, got := config.Properties["product"], srv.start.ClientProperties["product"]; want != got {
		t.Errorf("expected product %s got: %s", want, got)
	}

	if want, got := config.Properties["version"], srv.start.ClientProperties["version"]; want != got {
		t.Errorf("expected version %s got: %s", want, got)
	}
}

func TestOpen(t *testing.T) {
	rwc, srv := newSession(t)
	t.Cleanup(func() { rwc.Close() })
	go func() {
		srv.connectionOpen()
	}()

	if c, err := Open(rwc, defaultConfig()); err != nil {
		t.Fatalf("could not create connection: %v (%s)", c, err)
	}
}

// TestOpenTuneNegativeFrameSizeAllowsBrokerUnlimited verifies that
// Config.FrameSize < 0 is the caller's explicit "I want unlimited frame size"
// opt-in: when the broker also proposes FrameMax 0, the negotiated
// c.Config.FrameSize ends up 0 (true mutual-unlimited), matching what
// negotiateFrameSize(0, 0) would already produce for an explicit opt-in.
func TestOpenTuneNegativeFrameSizeAllowsBrokerUnlimited(t *testing.T) {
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
	config.FrameSize = -1

	c, err := Open(rwc, config)
	if err != nil {
		t.Fatalf("could not create connection: %v", err)
	}

	if c.Config.FrameSize != 0 {
		t.Fatalf("expected negotiated FrameSize 0 (unlimited), got %d", c.Config.FrameSize)
	}
	if got := c.maxFrameSize.Load(); got != 0 {
		t.Fatalf("expected maxFrameSize 0 (unlimited), got %d", got)
	}
}

// TestOpenTuneNegativeFrameSizeStillBoundByBroker verifies that opting into
// unlimited frame size (Config.FrameSize < 0) does not override a broker that
// itself proposes a real cap — the broker's cap still wins, exactly as it
// would for an explicit Config.FrameSize == 0 today.
func TestOpenTuneNegativeFrameSizeStillBoundByBroker(t *testing.T) {
	rwc, srv := newSession(t)
	t.Cleanup(func() { rwc.Close() })

	const brokerFrameMax = 65536

	go func() {
		srv.expectAMQP()
		srv.connectionStart()
		srv.send(0, &connectionTune{ChannelMax: 11, FrameMax: brokerFrameMax, Heartbeat: 10})
		srv.recv(0, &srv.tune)
		srv.recv(0, &connectionOpen{})
		srv.send(0, &connectionOpenOk{})
	}()

	config := defaultConfig()
	config.FrameSize = -1

	c, err := Open(rwc, config)
	if err != nil {
		t.Fatalf("could not create connection: %v", err)
	}

	if c.Config.FrameSize != brokerFrameMax {
		t.Fatalf("expected negotiated FrameSize %d (broker's cap), got %d", brokerFrameMax, c.Config.FrameSize)
	}
}

func TestOpenNegotiatesChannelMax(t *testing.T) {
	tests := []struct {
		name   string
		client uint16
		server uint16
		want   uint16
	}{
		{"client unset uses server", 0, 256, 256},
		{"client lower than server", 16, 256, 16},
		{"server lower than client", 512, 256, 256},
		{"client set and server unlimited", 16, 0, 16},
		{"both unlimited uses default", 0, 0, defaultChannelMax},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rwc, srv := newSession(t)
			t.Cleanup(func() { rwc.Close() })

			go func() {
				srv.expectAMQP()
				srv.connectionStart()
				srv.send(0, &connectionTune{ChannelMax: tt.server, FrameMax: 20000, Heartbeat: 10})
				srv.recv(0, &srv.tune)
				srv.recv(0, &connectionOpen{})
				srv.send(0, &connectionOpenOk{})
			}()

			config := defaultConfig()
			config.ChannelMax = tt.client

			c, err := Open(rwc, config)
			if err != nil {
				t.Fatalf("could not create connection: %v", err)
			}

			if got := c.Config.ChannelMax; got != tt.want {
				t.Fatalf("expected negotiated ChannelMax %d, got %d", tt.want, got)
			}
			if got := srv.tune.ChannelMax; got != tt.want {
				t.Fatalf("expected tune-ok ChannelMax %d, got %d", tt.want, got)
			}
		})
	}
}

// TestOpenDoesNotMutateCallerProvidedSASLCredentials guards against
// https://github.com/rabbitmq/amqp091-go/issues/387: Open must not zero out
// the password on the caller's own *PlainAuth (reached via Config.SASL)
// after a successful handshake, since callers commonly build one Config and
// reuse it across multiple DialConfig/Open calls (e.g. on reconnect).
func TestOpenDoesNotMutateCallerProvidedSASLCredentials(t *testing.T) {
	pa := &PlainAuth{Username: defaultLogin, Password: defaultPassword}
	config := Config{
		SASL:   []Authentication{pa},
		Vhost:  "/",
		Locale: defaultLocale,
	}

	rwc1, srv1 := newSession(t)
	t.Cleanup(func() { _ = rwc1.Close() })
	go func() {
		srv1.connectionOpen()
	}()

	if c, err := Open(rwc1, config); err != nil {
		t.Fatalf("could not create connection: %v (%s)", c, err)
	}

	if pa.Password != defaultPassword {
		t.Fatalf("Open zeroed out the caller-owned PlainAuth password: got %q, want %q", pa.Password, defaultPassword)
	}

	// Reuse the same Config for a second Open, as a caller reconnecting
	// with the original Config would. If the password had been zeroed
	// above, the server would observe an empty password here.
	rwc2, srv2 := newSession(t)
	t.Cleanup(func() { _ = rwc2.Close() })
	go func() {
		srv2.connectionOpen()
	}()

	if c, err := Open(rwc2, config); err != nil {
		t.Fatalf("could not create connection on second Open with reused Config: %v (%s)", c, err)
	}

	wantResponse := "\000" + defaultLogin + "\000" + defaultPassword
	if srv2.start.Response != wantResponse {
		t.Fatalf("second Open sent wrong SASL response: got %q, want %q", srv2.start.Response, wantResponse)
	}
}

func TestOpenDoesNotMutateCallerProvidedProperties(t *testing.T) {
	properties := Table{"connection_name": "shared"}

	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		rwc, srv := newSession(t)
		t.Cleanup(func() { _ = rwc.Close() })
		go srv.connectionOpen()

		config := defaultConfig()
		config.Properties = properties

		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := Open(rwc, config); err != nil {
				t.Errorf("could not create connection: %s", err)
				return
			}
			if _, ok := srv.start.ClientProperties["capabilities"]; !ok {
				t.Errorf("expected the client capabilities to be sent, got: %+v", srv.start.ClientProperties)
			}
		}()
	}
	wg.Wait()

	if len(properties) != 1 {
		t.Fatalf("Open changed the caller-owned Config.Properties: %+v", properties)
	}
}

func TestOpenAdvertisesClientCapabilities(t *testing.T) {
	libraryCapabilities := Table{
		serverCapabilityConnectionBlocked:          true,
		serverCapabilityConsumerCancelNotify:       true,
		serverCapabilityBasicNack:                  true,
		serverCapabilityPublisherConfirms:          true,
		serverCapabilityAuthenticationFailureClose: true,
		serverCapabilityExchangeExchangeBindings:   true,
	}

	tests := []struct {
		name      string
		requested Table
		extra     Table
	}{
		{name: "library defaults"},
		{
			name:      "merged with the caller's",
			requested: Table{"custom_capability": true, serverCapabilityConnectionBlocked: false},
			extra:     Table{"custom_capability": true},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rwc, srv := newSession(t)
			t.Cleanup(func() { _ = rwc.Close() })
			go srv.connectionOpen()

			config := defaultConfig()
			if tt.requested != nil {
				config.Properties = Table{"capabilities": tt.requested}
			}
			requestedBefore := Table(cloneMap(tt.requested))

			if _, err := Open(rwc, config); err != nil {
				t.Fatalf("could not create connection: %s", err)
			}

			want := Table(cloneMap(libraryCapabilities))
			for name, value := range tt.extra {
				want[name] = value
			}
			capabilities, _ := srv.start.ClientProperties["capabilities"].(Table)
			if !reflect.DeepEqual(capabilities, want) {
				t.Fatalf("expected capabilities %+v, got: %+v", want, capabilities)
			}
			if !reflect.DeepEqual(tt.requested, requestedBefore) {
				t.Fatalf("Open changed the caller-owned capabilities: %+v", tt.requested)
			}
		})
	}
}

// TestOpenCapturesOriginalSASLClone is a follow-up to the fix for
// https://github.com/rabbitmq/amqp091-go/issues/387: Open must retain an
// independent clone of the caller-provided Config.SASL candidates so
// Reconnect() can later restore them, without that clone aliasing the
// caller's own Authentication objects.
func TestOpenCapturesOriginalSASLClone(t *testing.T) {
	pa := &PlainAuth{Username: defaultLogin, Password: defaultPassword}
	config := Config{
		SASL:   []Authentication{pa},
		Vhost:  "/",
		Locale: defaultLocale,
	}

	rwc, srv := newSession(t)
	t.Cleanup(func() { _ = rwc.Close() })
	go func() {
		srv.connectionOpen()
	}()

	c, err := Open(rwc, config)
	if err != nil {
		t.Fatalf("could not create connection: %v (%s)", c, err)
	}

	if len(c.originalSASL) != 1 {
		t.Fatalf("expected 1 captured original SASL candidate, got %d", len(c.originalSASL))
	}

	clonedPa, ok := c.originalSASL[0].(*PlainAuth)
	if !ok {
		t.Fatalf("expected *PlainAuth, got %T", c.originalSASL[0])
	}

	if clonedPa == pa {
		t.Fatal("expected originalSASL to hold a clone, not the caller's own *PlainAuth pointer")
	}

	if clonedPa.Username != defaultLogin || clonedPa.Password != defaultPassword {
		t.Errorf("expected cloned credentials %s:%s, got %s:%s", defaultLogin, defaultPassword, clonedPa.Username, clonedPa.Password)
	}
}

// Connection recovery authenticates with the captured SASL credentials, so a
// secret replaced through UpdateSecret must reach them.
func TestUpdateSecretIsUsedByRecovery(t *testing.T) {
	plain := func(password string) Authentication {
		return &PlainAuth{Username: "user", Password: password}
	}
	amqplain := func(password string) Authentication {
		return &AMQPlainAuth{Username: "user", Password: password}
	}
	for _, tc := range []struct {
		name    string
		auth    func(password string) Authentication
		refused bool
		want    string
	}{
		{"PLAIN", plain, false, "new"},
		{"AMQPLAIN", amqplain, false, "new"},
		{"refused by the broker", plain, true, "old"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			auth := tc.auth("old")
			rwc, srv := newSession(t)
			t.Cleanup(func() { _ = rwc.Close() })
			go func() {
				srv.expectAMQP()
				srv.connectionStartWithMechanisms(auth.Mechanism(), true)
				srv.connectionTune()
				srv.recv(0, &connectionOpen{})
				srv.send(0, &connectionOpenOk{})
				srv.recv(0, &connectionUpdateSecret{})
				if tc.refused {
					srv.send(0, &connectionClose{ReplyCode: AccessRefused, ReplyText: "refused"})
					srv.recv(0, &connectionCloseOk{})
				} else {
					srv.send(0, &connectionUpdateSecretOk{})
				}
			}()

			config := defaultConfigWithAuth(auth)
			config.Recovery = &Recovery{
				ReconnectionConfig: &ReconnectionConfig{MaxRetryCount: 1, RetryInterval: time.Millisecond},
			}
			config.Dial = func(string, string) (net.Conn, error) {
				return nil, errors.New("mock dial error")
			}
			c, err := Open(rwc, config)
			if err != nil {
				t.Fatalf("could not create connection: %v", err)
			}
			c.url = "amqp://user:old@localhost:5672/"

			if err := c.UpdateSecret("new", "rotated"); (err != nil) != tc.refused {
				t.Fatalf("UpdateSecret: %v", err)
			}

			// The dial fails, after Reconnect has restored the credentials.
			c.closed.Store(true)
			_ = c.Reconnect()

			if want := tc.auth(tc.want); !reflect.DeepEqual(c.Config.SASL, []Authentication{want}) {
				t.Errorf("recovery would authenticate with %#v, want %#v", c.Config.SASL[0], want)
			}
			if !reflect.DeepEqual(auth, tc.auth("old")) {
				t.Errorf("the caller's Authentication was modified")
			}
		})
	}
}

func TestOpenClose_ShouldNotPanic(t *testing.T) {
	rwc, srv := newSession(t)
	t.Cleanup(func() {
		_ = rwc.Close()
	})

	go func() {
		srv.connectionOpen()
		srv.connectionClose()
	}()

	c, err := Open(rwc, defaultConfig())
	if err != nil {
		t.Fatalf("could not create connection: %v (%s)", c, err)
	}

	if err := c.Close(); err != nil {
		t.Fatalf("could not close connection: %s", err)
	}

	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("creating a channel on a closed connection should not panic: %s", r)
		}
	}()

	ch, err := c.Channel()
	if ch != nil {
		t.Fatalf("creating a channel on a closed connection should not succeed: %v, (%s)", ch, err)
	}
	if err != ErrClosed {
		t.Fatalf("error should be closed: %s", err)
	}
}

func TestChannelOpen(t *testing.T) {
	rwc, srv := newSession(t)
	t.Cleanup(func() { rwc.Close() })

	go func() {
		srv.connectionOpen()
		srv.channelOpen(1)
	}()

	c, err := Open(rwc, defaultConfig())
	if err != nil {
		t.Fatalf("could not create connection: %v (%s)", c, err)
	}

	ch, err := c.Channel()
	if err != nil {
		t.Fatalf("could not open channel: %v (%s)", ch, err)
	}
}

func TestOpenFailedSASLUnsupportedMechanisms(t *testing.T) {
	rwc, srv := newSession(t)
	t.Cleanup(func() { rwc.Close() })

	go func() {
		srv.expectAMQP()
		srv.connectionStartWithMechanisms("KERBEROS NTLM", false)
	}()

	c, err := Open(rwc, defaultConfig())
	if err != ErrSASL {
		t.Fatalf("expected ErrSASL got: %+v on %+v", err, c)
	}
}

func TestOpenAMQPlainAuth(t *testing.T) {
	auth := make(chan Table)
	rwc, srv := newSession(t)
	t.Cleanup(func() { rwc.Close() })

	go func() {
		srv.expectAMQP()
		srv.connectionStartWithMechanisms("AMQPLAIN", true)
		var authresp bytes.Buffer
		_ = writeLongstr(&authresp, srv.start.Response)
		table, _ := readTable(&authresp)
		srv.connectionTune()

		srv.recv(0, &connectionOpen{})
		srv.send(0, &connectionOpenOk{})

		auth <- table
	}()

	if c, err := Open(rwc, amqplainConfig()); err != nil {
		t.Fatalf("could not create connection: %v (%s)", c, err)
	}
	table := <-auth
	if table["LOGIN"] != defaultLogin {
		t.Fatalf("unexpected login: want: %s, got: %s", defaultLogin, table["LOGIN"])
	}
	if table["PASSWORD"] != defaultPassword {
		t.Fatalf("unexpected password: want: %s, got: %s", defaultPassword, table["PASSWORD"])
	}
}

func TestOpenFailedCredentials(t *testing.T) {
	rwc, srv := newSession(t)

	go func() {
		srv.expectAMQP()
		srv.connectionStart()
		// Now kill/timeout the connection indicating bad auth
		rwc.Close()
	}()

	c, err := Open(rwc, defaultConfig())
	if err != ErrCredentials {
		t.Fatalf("expected ErrCredentials got: %+v on %+v", err, c)
	}
}

func TestOpenFailedVhost(t *testing.T) {
	rwc, srv := newSession(t)

	go func() {
		srv.expectAMQP()
		srv.connectionStart()
		srv.connectionTune()
		srv.recv(0, &connectionOpen{})

		// Now kill/timeout the connection on bad Vhost
		rwc.Close()
	}()

	c, err := Open(rwc, defaultConfig())
	if err != ErrVhost {
		t.Fatalf("expected ErrVhost got: %+v on %+v", err, c)
	}
}

// TestOpenFailedServerClose covers a broker that rejects a handshake step with
// an explicit connection.close, as RabbitMQ does for a rejected login (when the
// client advertises authentication_failure_close) and for a rejected
// connection.open (vhost access refused, per-vhost or per-user connection limit
// reached). Open must surface the broker's reply code and text rather than the
// generic ErrCredentials / ErrVhost sentinels, which are only for a broker that
// drops the socket without saying why.
func TestOpenFailedServerClose(t *testing.T) {
	rejectOpen := func(srv *server) {
		srv.connectionStart()
		srv.connectionTune()
		srv.recv(0, &connectionOpen{})
	}
	rejectStartOk := func(srv *server) {
		srv.connectionStart()
	}

	tests := []struct {
		name     string
		code     uint16
		reason   string
		sentinel *Error
		reject   func(srv *server) // drives the handshake up to the rejected step
	}{
		{
			name:     "user connection limit reached",
			code:     NotAllowed,
			reason:   "NOT_ALLOWED - connection refused for user 'guest': user connection limit (1) is reached",
			sentinel: ErrVhost,
			reject:   rejectOpen,
		},
		{
			name:     "vhost connection limit reached",
			code:     NotAllowed,
			reason:   "NOT_ALLOWED - access to vhost '/' refused for user 'guest': connection limit (1) is reached",
			sentinel: ErrVhost,
			reject:   rejectOpen,
		},
		{
			name:     "vhost access refused",
			code:     NotAllowed,
			reason:   "NOT_ALLOWED - access to vhost '/' refused for user 'guest'",
			sentinel: ErrVhost,
			reject:   rejectOpen,
		},
		{
			name:     "login refused",
			code:     AccessRefused,
			reason:   "ACCESS_REFUSED - Login was refused using authentication mechanism PLAIN. For details see the broker logfile.",
			sentinel: ErrCredentials,
			reject:   rejectStartOk,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rwc, srv := newSession(t)
			t.Cleanup(func() { rwc.Close() })

			go func() {
				srv.expectAMQP()
				tt.reject(srv)
				srv.send(0, &connectionClose{ReplyCode: tt.code, ReplyText: tt.reason})
				srv.recv(0, &connectionCloseOk{})
			}()

			c, err := Open(rwc, defaultConfig())
			if err == tt.sentinel {
				t.Fatalf("expected the broker's connection.close reason, got sentinel %v on %+v", err, c)
			}
			var amqpErr *Error
			if !errors.As(err, &amqpErr) {
				t.Fatalf("expected *Error, got %T %v on %+v", err, err, c)
			}
			if amqpErr.Code != int(tt.code) || amqpErr.Reason != tt.reason || !amqpErr.Server {
				t.Fatalf("expected server error code %d reason %q, got %#v", tt.code, tt.reason, amqpErr)
			}
		})
	}
}

func TestConfirmMultipleOrdersDeliveryTags(t *testing.T) {
	rwc, srv := newSession(t)
	defer rwc.Close()

	go func() {
		srv.connectionOpen()
		srv.channelOpen(1)

		srv.recv(1, &confirmSelect{})
		srv.send(1, &confirmSelectOk{})

		srv.recv(1, &basicPublish{})
		srv.recv(1, &basicPublish{})
		srv.recv(1, &basicPublish{})
		srv.recv(1, &basicPublish{})

		// Single tag, plus multiple, should produce
		// 2, 1, 3, 4
		srv.send(1, &basicAck{DeliveryTag: 2})
		srv.send(1, &basicAck{DeliveryTag: 1})
		srv.send(1, &basicAck{DeliveryTag: 4, Multiple: true})

		srv.recv(1, &basicPublish{})
		srv.recv(1, &basicPublish{})
		srv.recv(1, &basicPublish{})
		srv.recv(1, &basicPublish{})

		// And some more, but in reverse order, multiple then one
		// 5, 6, 7, 8
		srv.send(1, &basicAck{DeliveryTag: 6, Multiple: true})
		srv.send(1, &basicAck{DeliveryTag: 8})
		srv.send(1, &basicAck{DeliveryTag: 7})
	}()

	c, err := Open(rwc, defaultConfig())
	if err != nil {
		t.Fatalf("could not create connection: %v (%s)", c, err)
	}

	ch, err := c.Channel()
	if err != nil {
		t.Fatalf("could not open channel: %v (%s)", ch, err)
	}

	confirm := ch.NotifyPublish(make(chan Confirmation))

	err = ch.Confirm(false)
	if err != nil {
		t.Fatalf("channel error setting confirm mode: %v (%s)", ch, err)
	}

	go func() {
		var e error
		if e = ch.PublishWithContext(context.TODO(), "", "q", false, false, Publishing{Body: []byte("pub 1")}); e != nil {
			t.Errorf("publish error: %v", err)
		}
		if e = ch.PublishWithContext(context.TODO(), "", "q", false, false, Publishing{Body: []byte("pub 2")}); e != nil {
			t.Errorf("publish error: %v", err)
		}
		if e = ch.PublishWithContext(context.TODO(), "", "q", false, false, Publishing{Body: []byte("pub 3")}); e != nil {
			t.Errorf("publish error: %v", err)
		}
		if e = ch.PublishWithContext(context.TODO(), "", "q", false, false, Publishing{Body: []byte("pub 4")}); e != nil {
			t.Errorf("publish error: %v", err)
		}
	}()

	// received out of order, consumed in order
	for i, tag := range []uint64{1, 2, 3, 4} {
		if ack := <-confirm; tag != ack.DeliveryTag {
			t.Fatalf("failed ack, expected ack#%d to be %d, got %d", i, tag, ack.DeliveryTag)
		}
	}

	go func() {
		var e error
		if e = ch.PublishWithContext(context.TODO(), "", "q", false, false, Publishing{Body: []byte("pub 5")}); e != nil {
			t.Errorf("publish error: %v", err)
		}
		if e = ch.PublishWithContext(context.TODO(), "", "q", false, false, Publishing{Body: []byte("pub 6")}); e != nil {
			t.Errorf("publish error: %v", err)
		}
		if e = ch.PublishWithContext(context.TODO(), "", "q", false, false, Publishing{Body: []byte("pub 7")}); e != nil {
			t.Errorf("publish error: %v", err)
		}
		if e = ch.PublishWithContext(context.TODO(), "", "q", false, false, Publishing{Body: []byte("pub 8")}); e != nil {
			t.Errorf("publish error: %v", err)
		}
	}()

	for i, tag := range []uint64{5, 6, 7, 8} {
		if ack := <-confirm; tag != ack.DeliveryTag {
			t.Fatalf("failed ack, expected ack#%d to be %d, got %d", i, tag, ack.DeliveryTag)
		}
	}
}

func TestConfirmNoWaitDoesNotWaitForReply(t *testing.T) {
	rwc, srv := newSession(t)
	defer rwc.Close()

	selected := make(chan confirmSelect, 1)
	go func() {
		srv.connectionOpen()
		srv.channelOpen(1)

		var m confirmSelect
		srv.recv(1, &m)
		selected <- m

		srv.recv(1, &basicPublish{})
	}()

	c, err := Open(rwc, defaultConfig())
	if err != nil {
		t.Fatalf("could not create connection: %v (%s)", c, err)
	}

	ch, err := c.Channel()
	if err != nil {
		t.Fatalf("could not open channel: %v (%s)", ch, err)
	}

	done := make(chan error, 1)
	go func() { done <- ch.Confirm(true) }()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("channel error setting confirm mode: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Confirm(true) waited for confirm.select-ok")
	}

	select {
	case m := <-selected:
		if !m.NoWait {
			t.Fatal("expected confirm.select with no-wait set")
		}
	case <-time.After(time.Second):
		t.Fatal("server did not receive confirm.select")
	}

	dc, err := ch.PublishWithDeferredConfirmWithContext(context.TODO(), "", "q", false, false, Publishing{Body: []byte("pub")})
	if err != nil {
		t.Fatalf("failed to publish: %v", err)
	}
	if dc == nil || dc.DeliveryTag != 1 {
		t.Fatalf("expected a deferred confirmation with delivery tag 1, got %+v", dc)
	}
}

func TestDeferredConfirmations(t *testing.T) {
	rwc, srv := newSession(t)
	defer rwc.Close()

	go func() {
		srv.connectionOpen()
		srv.channelOpen(1)

		srv.recv(1, &confirmSelect{})
		srv.send(1, &confirmSelectOk{})

		srv.recv(1, &basicPublish{})
		srv.recv(1, &basicPublish{})
		srv.recv(1, &basicPublish{})
		srv.recv(1, &basicPublish{})
	}()

	c, err := Open(rwc, defaultConfig())
	if err != nil {
		t.Fatalf("could not create connection: %v (%s)", c, err)
	}

	ch, err := c.Channel()
	if err != nil {
		t.Fatalf("could not open channel: %v (%s)", ch, err)
	}

	err = ch.Confirm(false)
	if err != nil {
		t.Fatalf("channel error setting confirm mode: %v (%s)", ch, err)
	}

	var results []*DeferredConfirmation
	for i := 1; i < 5; i++ {
		dc, err := ch.PublishWithDeferredConfirmWithContext(context.TODO(), "", "q", false, false, Publishing{Body: []byte("pub")})
		if err != nil {
			t.Fatalf("failed to PublishWithDeferredConfirm: %v", err)
		}
		results = append(results, dc)
	}

	acks := make(chan Confirmation, 4)
	for _, result := range results {
		go func(r *DeferredConfirmation) {
			acks <- Confirmation{Ack: r.Wait(), DeliveryTag: r.DeliveryTag}
		}(result)
	}

	// received out of order, consumed out of order
	assertReceive := func(ack Confirmation, tags ...uint64) {
		for _, tag := range tags {
			if tag == ack.DeliveryTag {
				return
			}
		}
		t.Fatalf("failed ack, expected ack to be in set %v, got %d", tags, ack.DeliveryTag)
	}
	srv.send(1, &basicAck{DeliveryTag: 2})
	assertReceive(<-acks, 2)
	srv.send(1, &basicAck{DeliveryTag: 1})
	assertReceive(<-acks, 1)
	srv.send(1, &basicAck{DeliveryTag: 4, Multiple: true})
	assertReceive(<-acks, 3, 4) // 3 and 4 are non-deterministic due to map ordering
	assertReceive(<-acks, 3, 4)
}

func TestNotifyClosesReusedPublisherConfirmChan(t *testing.T) {
	rwc, srv := newSession(t)

	go func() {
		srv.connectionOpen()
		srv.channelOpen(1)

		srv.recv(1, &confirmSelect{})
		srv.send(1, &confirmSelectOk{})

		srv.recv(0, &connectionClose{})
		srv.send(0, &connectionCloseOk{})
	}()

	c, err := Open(rwc, defaultConfig())
	if err != nil {
		t.Fatalf("could not create connection: %v (%s)", c, err)
	}

	ch, err := c.Channel()
	if err != nil {
		t.Fatalf("could not open channel: %v (%s)", ch, err)
	}

	ackAndNack := make(chan uint64)
	ch.NotifyConfirm(ackAndNack, ackAndNack)

	if err := ch.Confirm(false); err != nil {
		t.Fatalf("expected to enter confirm mode: %v", err)
	}

	if err := c.Close(); err != nil {
		t.Fatalf("could not close connection: %v (%s)", c, err)
	}
}

func TestNotifyClosesAllChansAfterConnectionClose(t *testing.T) {
	rwc, srv := newSession(t)

	go func() {
		srv.connectionOpen()
		srv.channelOpen(1)

		srv.recv(0, &connectionClose{})
		srv.send(0, &connectionCloseOk{})
	}()

	c, err := Open(rwc, defaultConfig())
	if err != nil {
		t.Fatalf("could not create connection: %v (%s)", c, err)
	}

	ch, err := c.Channel()
	if err != nil {
		t.Fatalf("could not open channel: %v (%s)", ch, err)
	}

	if err := c.Close(); err != nil {
		t.Fatalf("could not close connection: %v (%s)", c, err)
	}

	select {
	case err := <-c.NotifyClose(make(chan *Error)):
		if err != nil {
			t.Errorf("expected no error on NotifyClose after Connection.Close, got: %v", err)
		}
	case <-time.After(time.Millisecond):
		t.Errorf("expected to close NotifyClose chan after Connection.Close")
	}

	select {
	case err := <-ch.NotifyClose(make(chan *Error)):
		if err != nil {
			t.Errorf("expected no error on Channel.NotifyClose after Connection.Close, got: %v", err)
		}
	case <-time.After(time.Millisecond):
		t.Errorf("expected to close Connection.NotifyClose chan after Connection.Close")
	}

	select {
	case <-ch.NotifyFlow(make(chan bool)):
	case <-time.After(time.Millisecond):
		t.Errorf("expected to close Channel.NotifyFlow chan after Connection.Close")
	}

	select {
	case <-ch.NotifyCancel(make(chan string)):
	case <-time.After(time.Millisecond):
		t.Errorf("expected to close Channel.NotifyCancel chan after Connection.Close")
	}

	select {
	case <-ch.NotifyReturn(make(chan Return)):
	case <-time.After(time.Millisecond):
		t.Errorf("expected to close Channel.NotifyReturn chan after Connection.Close")
	}

	confirms := ch.NotifyPublish(make(chan Confirmation))

	select {
	case <-confirms:
	case <-time.After(time.Millisecond):
		t.Errorf("expected to close confirms on Channel.NotifyPublish chan after Connection.Close")
	}
}

// Should not panic when sending bodies split at different boundaries
func TestPublishBodySliceIssue74(t *testing.T) {
	rwc, srv := newSession(t)
	defer rwc.Close()

	const frameSize = 100
	const publishings = frameSize * 3

	done := make(chan bool)
	base := make([]byte, publishings)

	go func() {
		srv.connectionOpen()
		srv.channelOpen(1)

		for i := 0; i < publishings; i++ {
			srv.recv(1, &basicPublish{})
		}

		done <- true
	}()

	cfg := defaultConfig()
	cfg.FrameSize = frameSize

	c, err := Open(rwc, cfg)
	if err != nil {
		t.Fatalf("could not create connection: %v (%s)", c, err)
	}

	ch, err := c.Channel()
	if err != nil {
		t.Fatalf("could not open channel: %v (%s)", ch, err)
	}

	for i := 0; i < publishings; i++ {
		go func(ii int) {
			if err := ch.PublishWithContext(context.TODO(), "", "q", false, false, Publishing{Body: base[0:ii]}); err != nil {
				t.Errorf("publish error: %v", err)
			}
		}(i)
	}

	<-done
}

func TestPublishEncodeErrorKeepsConnectionOpen(t *testing.T) {
	rwc, srv := newSession(t)
	defer rwc.Close()

	done := make(chan bool)

	go func() {
		srv.connectionOpen()
		srv.channelOpen(1)
		srv.recv(1, &basicPublish{})
		done <- true
	}()

	c, err := Open(rwc, defaultConfig())
	if err != nil {
		t.Fatalf("could not create connection: %v (%s)", c, err)
	}

	ch, err := c.Channel()
	if err != nil {
		t.Fatalf("could not open channel: %v (%s)", ch, err)
	}

	key := string(make([]byte, 256))
	if err := ch.PublishWithContext(context.TODO(), "", key, false, false, Publishing{}); err == nil {
		t.Fatal("expected an error for a routing key longer than 255 bytes")
	}

	if err := ch.PublishWithContext(context.TODO(), "", "q", false, false, Publishing{}); err != nil {
		t.Fatalf("publish error after an encoding error: %v", err)
	}

	<-done

	if c.IsClosed() {
		t.Fatal("connection closed by an encoding error")
	}
}

// Should not panic when server and client have frame_size of 0
func TestPublishZeroFrameSizeIssue161(t *testing.T) {
	rwc, srv := newSession(t)
	defer rwc.Close()

	const frameSize = 0
	const publishings = 1
	done := make(chan bool)

	go func() {
		srv.connectionOpen()
		srv.channelOpen(1)

		for i := 0; i < publishings; i++ {
			srv.recv(1, &basicPublish{})
		}

		done <- true
	}()

	cfg := defaultConfig()
	cfg.FrameSize = frameSize

	c, err := Open(rwc, cfg)

	// override the tuned framesize with a hard 0, as would happen when rabbit is configured with 0
	c.Config.FrameSize = frameSize

	if err != nil {
		t.Fatalf("could not create connection: %v (%s)", c, err)
	}

	ch, err := c.Channel()
	if err != nil {
		t.Fatalf("could not open channel: %v (%s)", ch, err)
	}

	for i := 0; i < publishings; i++ {
		go func() {
			if err := ch.PublishWithContext(context.TODO(), "", "q", false, false, Publishing{Body: []byte("anything")}); err != nil {
				t.Errorf("publish error: %v", err)
			}
		}()
	}

	<-done
}

func TestPublishAndShutdownDeadlockIssue84(t *testing.T) {
	rwc, srv := newSession(t)
	defer rwc.Close()

	go func() {
		srv.connectionOpen()
		srv.channelOpen(1)
		srv.recv(1, &basicPublish{})
		// Mimic a broken io pipe so that Publish catches the error and goes into shutdown
		srv.S.Close()
	}()

	c, err := Open(rwc, defaultConfig())
	if err != nil {
		t.Fatalf("couldn't create connection: %v (%s)", c, err)
	}

	ch, err := c.Channel()
	if err != nil {
		t.Fatalf("couldn't open channel: %v (%s)", ch, err)
	}

	defer time.AfterFunc(500*time.Millisecond, func() { t.Fatalf("Publish deadlock") }).Stop()
	for {
		if err := ch.PublishWithContext(context.TODO(), "exchange", "q", false, false, Publishing{Body: []byte("test")}); err != nil {
			t.Log("successfully caught disconnect error", err)
			return
		}
	}
}

// TestChannelReturnsCloseRace ensures that receiving a basicReturn frame and
// sending the notification to the bound channel does not race with
// channel.shutdown() which closes all registered notification channels - checks
// for a "send on closed channel" panic
func TestChannelReturnsCloseRace(t *testing.T) {
	defer time.AfterFunc(5*time.Second, func() { t.Fatalf("Shutdown deadlock") }).Stop()
	ch := newChannel(&Connection{}, 1)

	// Register a channel to close in channel.shutdown()
	notify := make(chan Return, 1)
	ch.NotifyReturn(notify)

	go func() {
		for range notify {
			// Drain notifications
		}
	}()

	// Simulate receiving a load of returns (triggering a write to the above
	// channel) while we call shutdown concurrently
	go func() {
		for i := 0; i < 100; i++ {
			ch.dispatch(&basicReturn{})
		}
	}()

	ch.shutdown(nil)
}

// TestLeakClosedConsumersIssue264 ensures that closing a consumer with
// prefetched messages does not leak the buffering goroutine.
func TestLeakClosedConsumersIssue264(t *testing.T) {
	const tag = "consumer-tag"

	rwc, srv := newSession(t)
	defer rwc.Close()

	go func() {
		srv.connectionOpen()
		srv.channelOpen(1)

		srv.recv(1, &basicQos{})
		srv.send(1, &basicQosOk{})

		srv.recv(1, &basicConsume{})
		srv.send(1, &basicConsumeOk{ConsumerTag: tag})

		// This delivery is intended to be consumed
		srv.send(1, &basicDeliver{ConsumerTag: tag, DeliveryTag: 1})

		// This delivery is intended to be dropped
		srv.send(1, &basicDeliver{ConsumerTag: tag, DeliveryTag: 2})

		srv.recv(0, &connectionClose{})
		srv.send(0, &connectionCloseOk{})
		srv.C.Close()
	}()

	c, err := Open(rwc, defaultConfig())
	if err != nil {
		t.Fatalf("could not create connection: %v (%s)", c, err)
	}

	ch, err := c.Channel()
	if err != nil {
		t.Fatalf("could not open channel: %v (%s)", ch, err)
	}

	err = ch.Qos(2, 0, false)
	if err != nil {
		t.Fatalf("channel Qos error: %v (%s)", ch, err)
	}

	consumer, err := ch.Consume("queue", tag, false, false, false, false, nil)
	if err != nil {
		t.Fatalf("unexpected error during consumer: %v", err)
	}

	first := <-consumer
	if want, got := uint64(1), first.DeliveryTag; want != got {
		t.Fatalf("unexpected delivery tag: want: %d, got: %d", want, got)
	}

	if err := c.Close(); err != nil {
		t.Fatalf("unexpected error during connection close: %v", err)
	}

	if _, open := <-consumer; open {
		t.Fatalf("expected deliveries channel to be closed immediately when the connection is closed so not to leak the bufferDeliveries goroutine")
	}
}

func TestConcurrentClose_OnlyOneCloseFrameSent(t *testing.T) {
	const goroutines = 10

	rwc, srv := newSession(t)
	t.Cleanup(func() { rwc.Close() })

	go func() {
		srv.connectionOpen()
		srv.connectionClose()
	}()

	c, err := Open(rwc, defaultConfig())
	if err != nil {
		t.Fatalf("could not create connection: %v (%s)", c, err)
	}

	var wg sync.WaitGroup
	wg.Add(goroutines)
	start := make(chan struct{})
	errs := make([]error, goroutines)

	for i := 0; i < goroutines; i++ {
		go func(i int) {
			defer wg.Done()
			<-start
			errs[i] = c.Close()
		}(i)
	}
	close(start)
	wg.Wait()

	var nilCount int
	for _, err := range errs {
		switch err {
		case nil:
			nilCount++
		case ErrClosed:
			// expected for goroutines that did not win the closeOnce race
		default:
			t.Errorf("unexpected error: %v", err)
		}
	}
	if nilCount != 1 {
		t.Errorf("expected exactly 1 successful close, got %d", nilCount)
	}
}

func TestPublishWithContext_ContextCancelled(t *testing.T) {
	rwc, srv := newSession(t)
	defer rwc.Close()

	go func() {
		srv.connectionOpen()
		srv.channelOpen(1)
	}()

	c, err := Open(rwc, defaultConfig())
	if err != nil {
		t.Fatalf("could not create connection: %v (%s)", c, err)
	}

	ch, err := c.Channel()
	if err != nil {
		t.Fatalf("could not open channel: %v (%s)", ch, err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // cancel context immediately

	err = ch.PublishWithContext(ctx, "", "q", false, false, Publishing{Body: []byte("test")})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got: %v", err)
	}

}

func TestPublishWithDeferredConfirmWithContext_ContextCancelled(t *testing.T) {
	rwc, srv := newSession(t)
	defer rwc.Close()

	go func() {
		srv.connectionOpen()
		srv.channelOpen(1)
	}()

	c, err := Open(rwc, defaultConfig())
	if err != nil {
		t.Fatalf("could not create connection: %v (%s)", c, err)
	}

	ch, err := c.Channel()
	if err != nil {
		t.Fatalf("could not open channel: %v (%s)", ch, err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // cancel context immediately

	res, err := ch.PublishWithDeferredConfirmWithContext(ctx, "", "q", false, false, Publishing{Body: []byte("test")})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.DeadlineExceeded, got: %v", err)
	}
	if res != nil {
		t.Fatalf("expected nil, got %v", res)
	}

}

func TestPublishOversizedPropertyKeepsConnectionOpen(t *testing.T) {
	rwc, srv := newSession(t)
	defer rwc.Close()

	done := make(chan bool)

	go func() {
		srv.connectionOpen()
		srv.channelOpen(1)
		srv.recv(1, &basicPublish{})
		done <- true
	}()

	c, err := Open(rwc, defaultConfig())
	if err != nil {
		t.Fatalf("could not create connection: %v (%s)", c, err)
	}

	ch, err := c.Channel()
	if err != nil {
		t.Fatalf("could not open channel: %v (%s)", ch, err)
	}

	long := string(make([]byte, 256))
	for _, msg := range []Publishing{{CorrelationId: long}, {Headers: Table{long: "v"}}} {
		if err := ch.PublishWithContext(context.TODO(), "", "q", false, false, msg); err == nil {
			t.Fatal("expected an error for a short string longer than 255 bytes")
		}
	}

	if err := ch.PublishWithContext(context.TODO(), "", "q", false, false, Publishing{}); err != nil {
		t.Fatalf("publish error after a rejected publishing: %v", err)
	}

	<-done

	if c.IsClosed() {
		t.Fatal("connection closed by a rejected publishing")
	}
}

func TestMethodEncodeErrorKeepsConnectionOpen(t *testing.T) {
	rwc, srv := newSession(t)
	defer rwc.Close()

	done := make(chan bool)

	go func() {
		srv.connectionOpen()
		srv.channelOpen(1)
		srv.recv(1, &queueBind{})
		done <- true
	}()

	c, err := Open(rwc, defaultConfig())
	if err != nil {
		t.Fatalf("could not create connection: %v (%s)", c, err)
	}

	ch, err := c.Channel()
	if err != nil {
		t.Fatalf("could not open channel: %v (%s)", ch, err)
	}

	name := string(make([]byte, 256))
	if err := ch.QueueBind(name, "k", "x", true, nil); !errors.As(err, new(frameEncodeError)) {
		t.Fatalf("expected a frame encoding error for a queue name longer than 255 bytes, got: %v", err)
	}

	if err := ch.QueueBind("q", "k", "x", true, nil); err != nil {
		t.Fatalf("queue bind error after an encoding error: %v", err)
	}

	<-done

	if c.IsClosed() {
		t.Fatal("connection closed by an encoding error")
	}
}

func TestConsumeEncodeErrorKeepsExistingConsumer(t *testing.T) {
	consumeFuncs := map[string]func(ch *Channel, queue, tag string) (<-chan Delivery, error){
		"Consume": func(ch *Channel, queue, tag string) (<-chan Delivery, error) {
			return ch.Consume(queue, tag, false, false, false, false, nil)
		},
		"ConsumeWithContext": func(ch *Channel, queue, tag string) (<-chan Delivery, error) {
			return ch.ConsumeWithContext(context.Background(), queue, tag, false, false, false, false, nil)
		},
	}

	for name, consume := range consumeFuncs {
		t.Run(name, func(t *testing.T) {
			const tag = "c1"

			rwc, srv := newSession(t)
			defer rwc.Close()

			failed := make(chan struct{})
			done := make(chan struct{})

			go func() {
				defer close(done)
				srv.connectionOpen()
				srv.channelOpen(1)
				srv.recv(1, &basicConsume{})
				srv.send(1, &basicConsumeOk{ConsumerTag: tag})
				<-failed
				srv.send(1, &basicDeliver{ConsumerTag: tag, DeliveryTag: 1})
			}()

			c, err := Open(rwc, defaultConfig())
			if err != nil {
				t.Fatalf("could not create connection: %v (%s)", c, err)
			}

			ch, err := c.Channel()
			if err != nil {
				t.Fatalf("could not open channel: %v (%s)", ch, err)
			}

			deliveries, err := consume(ch, "q", tag)
			if err != nil {
				t.Fatalf("unexpected error during consume: %v", err)
			}

			if _, err := consume(ch, strings.Repeat("q", 256), tag); !errors.As(err, new(frameEncodeError)) {
				t.Fatalf("expected a frame encoding error for a queue name longer than 255 bytes, got: %v", err)
			}
			close(failed)

			select {
			case d, ok := <-deliveries:
				if !ok {
					t.Fatal("existing consumer's deliveries channel closed by an encoding error")
				}
				if d.DeliveryTag != 1 {
					t.Fatalf("unexpected delivery tag: want: 1, got: %d", d.DeliveryTag)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("existing consumer did not receive a delivery after an encoding error")
			}

			<-done

			ch.consumers.Lock()
			config, found := ch.consumers.configs[tag]
			ch.consumers.Unlock()
			if !found || config.Queue != "q" {
				t.Fatalf("expected the recorded consumer config for queue q, got: %+v (found: %v)", config, found)
			}
		})
	}
}

func TestQosReplayKeepsQosSetDuringReplay(t *testing.T) {
	rwc, srv := newSession(t)
	defer rwc.Close()

	appSent := make(chan struct{})
	firstReturned := make(chan struct{})

	go func() {
		srv.connectionOpen()
		srv.channelOpen(1)

		srv.recv(1, &basicQos{})
		srv.send(1, &basicQosOk{})

		if qos := srv.recv(1, &basicQos{}).(*basicQos); qos.PrefetchCount != 50 {
			t.Errorf("expected application prefetch count 50, got %d", qos.PrefetchCount)
		}
		close(appSent)
		if qos := srv.recv(1, &basicQos{}).(*basicQos); qos.PrefetchCount != 1 {
			t.Errorf("expected replayed prefetch count 1, got %d", qos.PrefetchCount)
		}
		srv.send(1, &basicQosOk{})
		<-firstReturned
		srv.send(1, &basicQosOk{})

		srv.recv(0, &connectionClose{})
		srv.send(0, &connectionCloseOk{})
		srv.C.Close()
	}()

	cfg := defaultConfig()
	cfg.Recovery = &Recovery{ReconnectionConfig: &ReconnectionConfig{MaxRetryCount: 1}}
	c, err := Open(rwc, cfg)
	if err != nil {
		t.Fatalf("could not create connection: %v", err)
	}
	ch, err := c.Channel()
	if err != nil {
		t.Fatalf("could not open channel: %v", err)
	}
	if err := ch.Qos(1, 0, false); err != nil {
		t.Fatalf("Qos error: %v", err)
	}

	// The application's Qos is in flight when the replay starts. Both calls
	// wait on ch.rpc, so either one can take the first basic.qos-ok.
	errs := make(chan error, 2)
	go func() { errs <- ch.Qos(50, 0, false) }()
	<-appSent
	go func() { errs <- ch.setupChannelBasic() }()

	if err := <-errs; err != nil {
		t.Fatalf("Qos or setupChannelBasic error: %v", err)
	}
	close(firstReturned)
	if err := <-errs; err != nil {
		t.Fatalf("Qos or setupChannelBasic error: %v", err)
	}

	qos := ch.QosConfig()
	if qos == nil {
		t.Fatalf("expected recorded QoS, got nil")
	}
	if qos.PrefetchCount != 50 {
		t.Errorf("expected recorded prefetch count 50, got %d", qos.PrefetchCount)
	}

	if err := c.Close(); err != nil {
		t.Fatalf("could not close connection: %v", err)
	}
}

func TestTopologyReplayKeepsRecordsRemovedDuringReplay(t *testing.T) {
	rwc, srv := newSession(t)
	defer rwc.Close()

	held := make(chan struct{})
	release := make(chan struct{})

	exchange := ExchangeConfig{Name: "ex", Kind: "direct"}
	queue := QueueConfig{DeclaredName: "q", ActualName: "q"}
	binding := BindingConfig{Queue: "q2", Key: "k", Exchange: "amq.direct"}
	exchangeBinding := ExchangeBindingConfig{Destination: "amq.topic", Key: "k", Source: "amq.fanout"}

	go func() {
		srv.connectionOpen()
		srv.channelOpen(1)

		srv.recv(1, &exchangeDeclare{})
		srv.send(1, &exchangeDeclareOk{})
		srv.recv(1, &queueDeclare{})
		srv.send(1, &queueDeclareOk{Queue: queue.ActualName})
		srv.recv(1, &queueBind{})
		srv.send(1, &queueBindOk{})
		srv.recv(1, &exchangeBind{})
		srv.send(1, &exchangeBindOk{})

		// Hold each replayed method until the test has removed its record.
		for _, m := range []struct{ req, res message }{
			{&exchangeDeclare{}, &exchangeDeclareOk{}},
			{&queueDeclare{}, &queueDeclareOk{Queue: queue.ActualName}},
			{&queueBind{}, &queueBindOk{}},
			{&exchangeBind{}, &exchangeBindOk{}},
		} {
			srv.recv(1, m.req)
			held <- struct{}{}
			<-release
			srv.send(1, m.res)
		}

		srv.recv(0, &connectionClose{})
		srv.send(0, &connectionCloseOk{})
		srv.C.Close()
	}()

	cfg := defaultConfig()
	cfg.Recovery = &Recovery{
		ReconnectionConfig: &ReconnectionConfig{MaxRetryCount: 1},
		TopologyRecovery:   &DefaultTopologyRecovery{},
	}
	c, err := Open(rwc, cfg)
	if err != nil {
		t.Fatalf("could not create connection: %v", err)
	}
	ch, err := c.Channel()
	if err != nil {
		t.Fatalf("could not open channel: %v", err)
	}
	if err := ch.ExchangeDeclare(exchange.Name, exchange.Kind, false, false, false, false, nil); err != nil {
		t.Fatalf("ExchangeDeclare error: %v", err)
	}
	if _, err := ch.QueueDeclare(queue.DeclaredName, false, false, false, false, nil); err != nil {
		t.Fatalf("QueueDeclare error: %v", err)
	}
	if err := ch.QueueBind(binding.Queue, binding.Key, binding.Exchange, false, nil); err != nil {
		t.Fatalf("QueueBind error: %v", err)
	}
	if err := ch.ExchangeBind(exchangeBinding.Destination, exchangeBinding.Key, exchangeBinding.Source, false, nil); err != nil {
		t.Fatalf("ExchangeBind error: %v", err)
	}

	replayErr := make(chan error, 1)
	go func() {
		_, err := c.recoverConnectionTopology([]*Channel{ch})
		replayErr <- err
	}()

	// The application deletes each entity while its replay waits for the reply.
	for _, remove := range []func(){
		func() { c.removeExchange(exchange.Name) },
		func() { c.removeQueue(queue.ActualName) },
		func() { c.removeBinding(binding) },
		func() { c.removeExchangeBinding(exchangeBinding) },
	} {
		<-held
		remove()
		release <- struct{}{}
	}

	if err := <-replayErr; err != nil {
		t.Fatalf("recoverConnectionTopology error: %v", err)
	}
	if config := c.getTopologyConfiguration(ch.id, false); !isEmptyTopology(config) {
		t.Errorf("expected removed entities to stay removed, got %+v", config)
	}

	if err := c.Close(); err != nil {
		t.Fatalf("could not close connection: %v", err)
	}
}

func TestTopologyReplaySkipsRecordsChangedBeforeReplay(t *testing.T) {
	rwc, srv := newSession(t)
	defer rwc.Close()

	held := make(chan string)
	release := make(chan struct{})

	exchanges := []ExchangeConfig{{Name: "ex1", Kind: "direct"}, {Name: "ex2", Kind: "direct"}}
	removedQueue := QueueConfig{DeclaredName: "q1", ActualName: "q1"}
	changedQueue := QueueConfig{DeclaredName: "q2", ActualName: "q2"}
	binding := BindingConfig{Queue: "q3", Key: "k", Exchange: "amq.direct"}
	exchangeBinding := ExchangeBindingConfig{Destination: "amq.topic", Key: "k", Source: "amq.fanout"}

	go func() {
		// A failed expectation ends this goroutine, so close the pipe to fail the replay instead of hanging it.
		defer srv.C.Close()

		srv.connectionOpen()
		srv.channelOpen(1)

		for range exchanges {
			srv.recv(1, &exchangeDeclare{})
			srv.send(1, &exchangeDeclareOk{})
		}
		for _, qc := range []QueueConfig{removedQueue, changedQueue} {
			srv.recv(1, &queueDeclare{})
			srv.send(1, &queueDeclareOk{Queue: qc.ActualName})
		}
		srv.recv(1, &queueBind{})
		srv.send(1, &queueBindOk{})
		srv.recv(1, &exchangeBind{})
		srv.send(1, &exchangeBindOk{})

		// Hold the first replayed exchange while the test changes the records.
		held <- srv.recv(1, &exchangeDeclare{}).(*exchangeDeclare).Exchange
		<-release
		srv.send(1, &exchangeDeclareOk{})

		// Every other entity must be skipped, so the next frame is the close.
		srv.recv(0, &connectionClose{})
		srv.send(0, &connectionCloseOk{})
	}()

	cfg := defaultConfig()
	cfg.Recovery = &Recovery{
		ReconnectionConfig: &ReconnectionConfig{MaxRetryCount: 1},
		TopologyRecovery:   &DefaultTopologyRecovery{},
	}
	c, err := Open(rwc, cfg)
	if err != nil {
		t.Fatalf("could not create connection: %v", err)
	}
	ch, err := c.Channel()
	if err != nil {
		t.Fatalf("could not open channel: %v", err)
	}
	for _, ec := range exchanges {
		if err := ch.ExchangeDeclare(ec.Name, ec.Kind, false, false, false, false, nil); err != nil {
			t.Fatalf("ExchangeDeclare error: %v", err)
		}
	}
	for _, qc := range []QueueConfig{removedQueue, changedQueue} {
		if _, err := ch.QueueDeclare(qc.DeclaredName, false, false, false, false, nil); err != nil {
			t.Fatalf("QueueDeclare error: %v", err)
		}
	}
	if err := ch.QueueBind(binding.Queue, binding.Key, binding.Exchange, false, nil); err != nil {
		t.Fatalf("QueueBind error: %v", err)
	}
	if err := ch.ExchangeBind(exchangeBinding.Destination, exchangeBinding.Key, exchangeBinding.Source, false, nil); err != nil {
		t.Fatalf("ExchangeBind error: %v", err)
	}

	replayErr := make(chan error, 1)
	go func() {
		skipped, err := c.recoverConnectionTopology([]*Channel{ch})
		if len(skipped) > 0 {
			t.Errorf("expected no skipped entities, got %v", skipped)
		}
		replayErr <- err
	}()

	replayedExchange := <-held
	removedExchange := exchanges[0].Name
	if replayedExchange == removedExchange {
		removedExchange = exchanges[1].Name
	}
	// The application deletes or re-declares the entities the replay has not reached yet.
	c.removeExchange(removedExchange)
	c.removeQueue(removedQueue.ActualName)
	redeclared := changedQueue
	redeclared.Durable = true
	c.recordQueue(ch.id, redeclared)
	c.removeBinding(binding)
	c.removeExchangeBinding(exchangeBinding)
	close(release)

	if err := <-replayErr; err != nil {
		t.Fatalf("recoverConnectionTopology error: %v", err)
	}
	config := c.getTopologyConfiguration(ch.id, false)
	if _, ok := config.Exchanges[replayedExchange]; !ok || len(config.Exchanges) != 1 {
		t.Errorf("expected only exchange %q to stay recorded, got %+v", replayedExchange, config.Exchanges)
	}
	if len(config.Queues) != 1 || !reflect.DeepEqual(config.Queues[redeclared.ActualName], redeclared) {
		t.Errorf("expected only the re-declared queue %+v to stay recorded, got %+v", redeclared, config.Queues)
	}
	if len(config.Bindings) != 0 || len(config.ExchangeBindings) != 0 {
		t.Errorf("expected removed bindings to stay removed, got %+v and %+v", config.Bindings, config.ExchangeBindings)
	}

	if err := c.Close(); err != nil {
		t.Fatalf("could not close connection: %v", err)
	}
}

// runMockBroker runs script as the broker end of a new session and returns the
// client end. Cleanup waits for script so that its failures are reported.
func runMockBroker(t *testing.T, script func(srv *server)) io.ReadWriteCloser {
	t.Helper()
	rwc, srv := newSession(t)
	stall := time.AfterFunc(5*time.Second, func() { _ = rwc.Close() })
	done := make(chan struct{})
	t.Cleanup(func() {
		stall.Stop()
		_ = rwc.Close()
		<-done
	})
	go func() {
		defer close(done)
		script(srv)
	}()
	return rwc
}

func txRecoveryConfig() Config {
	config := defaultConfig()
	config.Recovery = &Recovery{
		ReconnectionConfig: &ReconnectionConfig{MaxRetryCount: 1, RetryInterval: time.Millisecond},
		ConnectionRecovery: &DefaultConnectionRecovery{},
	}
	return config
}

// recoverTxChannel closes the channel with a soft error and expects the client
// to reopen it and replay tx.select.
func (t *server) recoverTxChannel(id int) {
	t.send(id, &channelClose{ReplyCode: NotFound, ReplyText: "NOT_FOUND"})
	t.recv(id, &channelCloseOk{})
	t.channelOpen(id)
	t.recv(id, &txSelect{})
	t.send(id, &txSelectOk{})
}

func waitForChannelRecovery(t *testing.T, states chan *StateChanged) {
	t.Helper()
	timeout := time.After(5 * time.Second)
	reconnecting := false
	for {
		select {
		case sc := <-states:
			if sc.To == StateReconnecting {
				reconnecting = true
			}
			if reconnecting && sc.To == StateOpen {
				return
			}
		case <-timeout:
			t.Fatal("timed out waiting for channel recovery")
		}
	}
}

func TestTxCommitAfterRecoveryDiscardedPendingWork(t *testing.T) {
	tests := []struct {
		name   string
		work   func(ch *Channel) error
		expect message
	}{
		{"publish", func(ch *Channel) error { return ch.Publish("", "q", false, false, Publishing{Body: []byte("m1")}) }, &basicPublish{}},
		{"ack", func(ch *Channel) error { return ch.Ack(1, false) }, &basicAck{}},
		{"nack", func(ch *Channel) error { return ch.Nack(1, false, true) }, &basicNack{}},
		{"reject", func(ch *Channel) error { return ch.Reject(1, true) }, &basicReject{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rwc := runMockBroker(t, func(srv *server) {
				srv.connectionOpen()
				srv.channelOpen(1)
				srv.recv(1, &txSelect{})
				srv.send(1, &txSelectOk{})
				srv.recv(1, tt.expect)
				srv.recoverTxChannel(1)
				// The aborted commit must roll back instead of committing.
				srv.recv(1, &txRollback{})
				srv.send(1, &txRollbackOk{})
				srv.recv(1, &txCommit{})
				srv.send(1, &txCommitOk{})
				srv.connectionClose()
			})

			c, err := Open(rwc, txRecoveryConfig())
			if err != nil {
				t.Fatalf("could not create connection: %v", err)
			}
			ch, err := c.Channel()
			if err != nil {
				t.Fatalf("could not open channel: %v", err)
			}
			states := make(chan *StateChanged, 10)
			ch.NotifyStateChange(states)
			if err := ch.Tx(); err != nil {
				t.Fatalf("Tx failed: %v", err)
			}
			if err := tt.work(ch); err != nil {
				t.Fatalf("transactional work failed: %v", err)
			}
			waitForChannelRecovery(t, states)

			if err := ch.TxCommit(); err != ErrTxAborted {
				t.Fatalf("expected ErrTxAborted, got %v", err)
			}
			if err := ch.TxCommit(); err != nil {
				t.Fatalf("expected the next commit to succeed, got %v", err)
			}
			if err := c.Close(); err != nil {
				t.Fatalf("could not close connection: %v", err)
			}
		})
	}
}

func TestTxCommitAfterRecoveryWithoutPendingWork(t *testing.T) {
	rwc := runMockBroker(t, func(srv *server) {
		srv.connectionOpen()
		srv.channelOpen(1)
		srv.recv(1, &txSelect{})
		srv.send(1, &txSelectOk{})
		srv.recv(1, &basicPublish{})
		srv.recv(1, &txCommit{})
		srv.send(1, &txCommitOk{})
		srv.recoverTxChannel(1)
		srv.recv(1, &txCommit{})
		srv.send(1, &txCommitOk{})
		srv.connectionClose()
	})

	c, err := Open(rwc, txRecoveryConfig())
	if err != nil {
		t.Fatalf("could not create connection: %v", err)
	}
	ch, err := c.Channel()
	if err != nil {
		t.Fatalf("could not open channel: %v", err)
	}
	states := make(chan *StateChanged, 10)
	ch.NotifyStateChange(states)
	if err := ch.Tx(); err != nil {
		t.Fatalf("Tx failed: %v", err)
	}
	if err := ch.Publish("", "q", false, false, Publishing{Body: []byte("m1")}); err != nil {
		t.Fatalf("Publish failed: %v", err)
	}
	if err := ch.TxCommit(); err != nil {
		t.Fatalf("TxCommit failed: %v", err)
	}
	waitForChannelRecovery(t, states)

	if err := ch.TxCommit(); err != nil {
		t.Fatalf("expected commit after recovery to succeed, got %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("could not close connection: %v", err)
	}
}

func TestTxWithoutRecoveryIsNotTracked(t *testing.T) {
	rwc := runMockBroker(t, func(srv *server) {
		srv.connectionOpen()
		srv.channelOpen(1)
		srv.recv(1, &txSelect{})
		srv.send(1, &txSelectOk{})
		srv.recv(1, &basicPublish{})
		srv.recv(1, &txCommit{})
		srv.send(1, &txCommitOk{})
		srv.recv(1, &basicAck{})
		srv.recv(1, &txRollback{})
		srv.send(1, &txRollbackOk{})
		srv.connectionClose()
	})

	c, err := Open(rwc, defaultConfig())
	if err != nil {
		t.Fatalf("could not create connection: %v", err)
	}
	ch, err := c.Channel()
	if err != nil {
		t.Fatalf("could not open channel: %v", err)
	}
	if err := ch.Tx(); err != nil {
		t.Fatalf("Tx failed: %v", err)
	}
	if ch.tx.enabled.Load() {
		t.Fatal("Tx recorded transaction mode with recovery disabled")
	}
	if err := ch.Publish("", "q", false, false, Publishing{Body: []byte("m1")}); err != nil {
		t.Fatalf("Publish failed: %v", err)
	}
	if err := ch.TxCommit(); err != nil {
		t.Fatalf("TxCommit failed: %v", err)
	}
	if err := ch.Ack(1, false); err != nil {
		t.Fatalf("Ack failed: %v", err)
	}
	if err := ch.TxRollback(); err != nil {
		t.Fatalf("TxRollback failed: %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("could not close connection: %v", err)
	}
}

func TestTxRollbackAfterRecoveryDiscardedPendingWork(t *testing.T) {
	rwc := runMockBroker(t, func(srv *server) {
		srv.connectionOpen()
		srv.channelOpen(1)
		srv.recv(1, &txSelect{})
		srv.send(1, &txSelectOk{})
		srv.recv(1, &basicPublish{})
		srv.recoverTxChannel(1)
		srv.recv(1, &txRollback{})
		srv.send(1, &txRollbackOk{})
		srv.recv(1, &txCommit{})
		srv.send(1, &txCommitOk{})
		srv.connectionClose()
	})

	c, err := Open(rwc, txRecoveryConfig())
	if err != nil {
		t.Fatalf("could not create connection: %v", err)
	}
	ch, err := c.Channel()
	if err != nil {
		t.Fatalf("could not open channel: %v", err)
	}
	states := make(chan *StateChanged, 10)
	ch.NotifyStateChange(states)
	if err := ch.Tx(); err != nil {
		t.Fatalf("Tx failed: %v", err)
	}
	if err := ch.Publish("", "q", false, false, Publishing{Body: []byte("m1")}); err != nil {
		t.Fatalf("Publish failed: %v", err)
	}
	waitForChannelRecovery(t, states)

	if err := ch.TxRollback(); err != nil {
		t.Fatalf("expected the rollback of an aborted transaction to succeed, got %v", err)
	}
	if err := ch.TxCommit(); err != nil {
		t.Fatalf("expected the commit after the rollback to succeed, got %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("could not close connection: %v", err)
	}
}

// blockingChannelRecovery holds the first channel recovery until release is closed.
type blockingChannelRecovery struct {
	DefaultConnectionRecovery
	once    sync.Once
	closed  chan struct{}
	release chan struct{}
}

func (r *blockingChannelRecovery) OnChannelClose(ch *Channel, err *Error) {
	r.once.Do(func() {
		close(r.closed)
		<-r.release
	})
	r.DefaultConnectionRecovery.OnChannelClose(ch, err)
}

func TestTxCommitOnClosedChannelKeepsPendingWork(t *testing.T) {
	rwc := runMockBroker(t, func(srv *server) {
		srv.connectionOpen()
		srv.channelOpen(1)
		srv.recv(1, &txSelect{})
		srv.send(1, &txSelectOk{})
		srv.recv(1, &basicPublish{})
		srv.recoverTxChannel(1)
		srv.recv(1, &txRollback{})
		srv.send(1, &txRollbackOk{})
		srv.connectionClose()
	})

	recovery := &blockingChannelRecovery{closed: make(chan struct{}), release: make(chan struct{})}
	config := txRecoveryConfig()
	config.Recovery.ConnectionRecovery = recovery
	c, err := Open(rwc, config)
	if err != nil {
		t.Fatalf("could not create connection: %v", err)
	}
	ch, err := c.Channel()
	if err != nil {
		t.Fatalf("could not open channel: %v", err)
	}
	states := make(chan *StateChanged, 10)
	ch.NotifyStateChange(states)
	if err := ch.Tx(); err != nil {
		t.Fatalf("Tx failed: %v", err)
	}
	if err := ch.Publish("", "q", false, false, Publishing{Body: []byte("m1")}); err != nil {
		t.Fatalf("Publish failed: %v", err)
	}

	// The channel is closed and resetState has not run yet.
	<-recovery.closed
	if err := ch.TxCommit(); err != ErrClosed {
		t.Fatalf("expected ErrClosed from a commit on a closed channel, got %v", err)
	}
	close(recovery.release)
	waitForChannelRecovery(t, states)

	if err := ch.TxCommit(); err != ErrTxAborted {
		t.Fatalf("expected ErrTxAborted, got %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("could not close connection: %v", err)
	}
}

func TestTxCommitReportsAbortWhenRollbackIsCut(t *testing.T) {
	rwc := runMockBroker(t, func(srv *server) {
		srv.connectionOpen()
		srv.channelOpen(1)
		srv.recv(1, &txSelect{})
		srv.send(1, &txSelectOk{})
		srv.recv(1, &basicPublish{})
		srv.recoverTxChannel(1)
		srv.recv(1, &txRollback{})
		// Close the channel instead of answering the substituted rollback.
		srv.recoverTxChannel(1)
		srv.recv(1, &txCommit{})
		srv.send(1, &txCommitOk{})
		srv.connectionClose()
	})

	c, err := Open(rwc, txRecoveryConfig())
	if err != nil {
		t.Fatalf("could not create connection: %v", err)
	}
	ch, err := c.Channel()
	if err != nil {
		t.Fatalf("could not open channel: %v", err)
	}
	states := make(chan *StateChanged, 10)
	ch.NotifyStateChange(states)
	if err := ch.Tx(); err != nil {
		t.Fatalf("Tx failed: %v", err)
	}
	if err := ch.Publish("", "q", false, false, Publishing{Body: []byte("m1")}); err != nil {
		t.Fatalf("Publish failed: %v", err)
	}
	waitForChannelRecovery(t, states)

	if err := ch.TxCommit(); err != ErrTxAborted {
		t.Fatalf("expected ErrTxAborted, got %v", err)
	}
	waitForChannelRecovery(t, states)

	if err := ch.TxCommit(); err != nil {
		t.Fatalf("expected the next commit to succeed, got %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("could not close connection: %v", err)
	}
}
