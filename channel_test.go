// Copyright (c) 2026 Broadcom, Inc. All Rights Reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package amqp091

import (
	"bytes"
	"fmt"
	"math"
	"reflect"
	"testing"
	"time"
)

func TestChannelFlowDispatchDropsNotificationOnFullListener(t *testing.T) {
	t.Parallel()

	listener := make(chan bool, 1)
	listener <- false // pre-fill to capacity

	ch := &Channel{consumers: makeConsumers()}
	ch.flows = append(ch.flows, listener)
	ch.closed.Store(true) // prevent send() from accessing nil connection

	done := make(chan struct{})
	go func() {
		defer close(done)
		ch.dispatch(&channelFlow{Active: true})
	}()

	select {
	case <-done:
		if len(listener) != 1 {
			t.Fatalf("expected listener to retain 1 item (notification dropped), got %d", len(listener))
		}
	case <-time.After(6 * time.Second):
		t.Fatal("channelFlow dispatch blocked on full listener for more than 6 seconds")
	}
}

func TestBasicCancelDispatchDropsNotificationOnFullListener(t *testing.T) {
	t.Parallel()

	listener := make(chan string, 1)
	listener <- "existing-tag" // pre-fill to capacity

	ch := &Channel{connection: &Connection{}, consumers: makeConsumers()}
	ch.cancels = append(ch.cancels, listener)
	ch.closed.Store(true)

	done := make(chan struct{})
	go func() {
		defer close(done)
		ch.dispatch(&basicCancel{ConsumerTag: "new-tag"})
	}()

	select {
	case <-done:
		if len(listener) != 1 {
			t.Fatalf("expected listener to retain 1 item (notification dropped), got %d", len(listener))
		}
	case <-time.After(6 * time.Second):
		t.Fatal("basicCancel dispatch blocked on full listener for more than 6 seconds")
	}
}

func TestBasicCancelDispatchAcknowledgesOnlyWhenServerAccepts(t *testing.T) {
	testCases := []struct {
		name       string
		properties Table
		wantReply  bool
	}{
		{"enabled", Table{"capabilities": Table{serverCapabilityAcceptConsumerCancelOk: true}}, true},
		{"disabled", Table{"capabilities": Table{serverCapabilityAcceptConsumerCancelOk: false}}, false},
		{"missing capability", Table{"capabilities": Table{serverCapabilityConsumerCancelNotify: true}}, false},
		{"missing capabilities", Table{}, false},
		{"nil properties", nil, false},
		{"invalid capabilities", Table{"capabilities": "true"}, false},
		{"non-boolean capability", Table{"capabilities": Table{serverCapabilityAcceptConsumerCancelOk: "true"}}, false},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			for _, registered := range []bool{true, false} {
				name := "unknown consumer"
				if registered {
					name = "registered consumer"
				}
				t.Run(name, func(t *testing.T) {
					var output bytes.Buffer
					conn := &Connection{Properties: tc.properties, writer: &writer{w: &output}}
					ch := newChannel(conn, 1)
					t.Cleanup(func() { ch.consumers.close() })
					const tag = "ctag"
					if registered {
						ch.consumers.add(tag, make(chan Delivery), consumerConfig{Consumer: tag})
					}
					listener := ch.NotifyCancel(make(chan string, 1))

					ch.dispatch(&basicCancel{ConsumerTag: tag})

					select {
					case got := <-listener:
						if got != tag {
							t.Fatalf("cancel notification = %q, want %q", got, tag)
						}
					default:
						t.Fatal("missing cancel notification")
					}
					if _, ok := ch.consumers.queueForTag(tag); ok {
						t.Fatal("cancelled consumer remains registered")
					}
					if !tc.wantReply {
						if output.Len() != 0 {
							t.Fatal("sent a response without server capability support")
						}
						return
					}
					f, err := (&reader{r: &output}).ReadFrame()
					if err != nil {
						t.Fatalf("read cancel response: %v", err)
					}
					method, ok := f.(*methodFrame)
					if !ok || method.ChannelId != ch.id {
						t.Fatalf("unexpected response frame: %#v", f)
					}
					reply, ok := method.Method.(*basicCancelOk)
					if !ok || reply.ConsumerTag != tag {
						t.Fatalf("unexpected cancel response: %#v", method.Method)
					}
					if output.Len() != 0 {
						t.Fatal("sent more than one response")
					}
				})
			}
		})
	}
}

func TestBasicReturnDispatchDropsNotificationOnFullListener(t *testing.T) {
	t.Parallel()

	listener := make(chan Return, 1)
	listener <- Return{} // pre-fill to capacity

	ch := &Channel{consumers: makeConsumers()}
	ch.returns = append(ch.returns, listener)
	ch.closed.Store(true)

	done := make(chan struct{})
	go func() {
		defer close(done)
		ch.dispatch(&basicReturn{})
	}()

	select {
	case <-done:
		if len(listener) != 1 {
			t.Fatalf("expected listener to retain 1 item (notification dropped), got %d", len(listener))
		}
	case <-time.After(6 * time.Second):
		t.Fatal("basicReturn dispatch blocked on full listener for more than 6 seconds")
	}
}

func TestRecvContentBodyPreallocationIsBounded(t *testing.T) {
	testCases := []struct {
		name       string
		headerSize uint64
		frameSize  int
		wantCap    int
	}{
		{
			// A server advertising a 1 MiB body into a connection negotiated
			// at 128 KiB must not pre-allocate more than FrameSize bytes.
			name:       "header size larger than FrameSize is capped",
			headerSize: 1 << 20, // 1 MiB declared body
			frameSize:  131072,  // 128 KiB negotiated FrameSize
			wantCap:    131072,
		},
		{
			name:       "header size equal to FrameSize is not inflated",
			headerSize: 131072,
			frameSize:  131072,
			wantCap:    131072,
		},
		{
			// When the declared body fits within FrameSize, use the exact
			// declared size as the pre-allocation hint.
			name:       "header size smaller than FrameSize uses header size",
			headerSize: 1024,
			frameSize:  131072,
			wantCap:    1024,
		},
		{
			name:       "header size larger than FrameSize above defaultFrameSize is capped",
			headerSize: 10 << 20,
			frameSize:  1 << 20,
			wantCap:    1 << 20,
		},
		{
			name:       "FrameSize zero uses header size within defaultFrameSize",
			headerSize: 1024,
			frameSize:  0,
			wantCap:    1024,
		},
		{
			name:       "FrameSize zero caps header size just above defaultFrameSize",
			headerSize: defaultFrameSize + 1,
			frameSize:  0,
			wantCap:    defaultFrameSize,
		},
		{
			name:       "FrameSize zero caps hostile header size",
			headerSize: math.MaxUint64,
			frameSize:  0,
			wantCap:    defaultFrameSize,
		},
		{
			name:       "FrameSizeUnlimited caps hostile header size",
			headerSize: math.MaxUint64,
			frameSize:  FrameSizeUnlimited,
			wantCap:    defaultFrameSize,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ch := &Channel{
				connection: &Connection{Config: Config{FrameSize: tc.frameSize}},
				header:     &headerFrame{Size: tc.headerSize},
			}

			// Deliver a small body chunk that does not complete the message so
			// dispatch is not triggered; we only want to inspect the cap.
			ch.recvContent(&bodyFrame{Body: []byte("hello")})

			if cap(ch.body) != tc.wantCap {
				t.Fatalf("body buffer cap = %d, want %d", cap(ch.body), tc.wantCap)
			}
		})
	}
}

func TestQosNegativeReturnsError(t *testing.T) {
	ch := &Channel{}
	if err := ch.validateQos(-1, 0); err == nil {
		t.Fatal("expected error for negative prefetchCount")
	}
	if err := ch.validateQos(0, -1); err == nil {
		t.Fatal("expected error for negative prefetchSize")
	}
	if err := ch.validateQos(-1, -1); err == nil {
		t.Fatal("expected error for negative prefetchCount and prefetchSize")
	}
	if err := ch.validateQos(0, 0); err != nil {
		t.Fatalf("unexpected error for zero values: %v", err)
	}
	if err := ch.validateQos(10, 0); err != nil {
		t.Fatalf("unexpected error for positive prefetchCount with zero prefetchSize: %v", err)
	}
}

func TestQosPrefetchCountUpperBound(t *testing.T) {
	ch := &Channel{}
	// Call validateQos directly, as a valid Qos would proceed to send to the
	// broker and panic on the nil connection.
	if err := ch.validateQos(math.MaxUint16, 0); err != nil {
		t.Fatalf("unexpected error for prefetchCount=%d: %v", math.MaxUint16, err)
	}
	for _, prefetchCount := range []int{math.MaxUint16 + 1, math.MaxInt32} {
		// Validate that Channel.Qos returns early without contacting the broker.
		err := ch.Qos(prefetchCount, 0, false)
		if err == nil {
			t.Fatalf("expected error for prefetchCount=%d, got nil", prefetchCount)
		}
		expectedErr := fmt.Sprintf("amqp: prefetchCount must not exceed 65535 (got %d)", prefetchCount)
		if err.Error() != expectedErr {
			t.Fatalf("expected error %q, got %q", expectedErr, err.Error())
		}
	}
}

func TestQosPrefetchSizeUnsupported(t *testing.T) {
	ch := &Channel{}
	testCases := []struct {
		name          string
		prefetchCount int
		prefetchSize  int
		expectedErr   string
	}{
		{
			name:          "zero prefetchCount with positive prefetchSize",
			prefetchCount: 0,
			prefetchSize:  1,
			expectedErr:   "amqp: prefetchSize is unsupported by RabbitMQ, must be 0 (got 1)",
		},
		{
			name:          "positive prefetchCount with positive prefetchSize",
			prefetchCount: 10,
			prefetchSize:  1024,
			expectedErr:   "amqp: prefetchSize is unsupported by RabbitMQ, must be 0 (got 1024)",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// Validate that Channel.Qos returns early without contacting the broker.
			err := ch.Qos(tc.prefetchCount, tc.prefetchSize, false)
			if err == nil {
				t.Fatalf("expected error for non-zero prefetchSize %d, got nil", tc.prefetchSize)
			}
			if err.Error() != tc.expectedErr {
				t.Fatalf("expected error %q, got %q", tc.expectedErr, err.Error())
			}
		})
	}
}

// TestReconnectChannelAbortsWhenCloseWonTheRace mirrors
// TestReconnectAbortsWhenCloseWonTheRace (connection_unit_test.go) at the
// channel level: reconnectChannel() passes its top-of-function
// IsRecoveryEnabled() check *before* Close() marks closeInit, then blocks
// trying to acquire ch.reconnecting (held here to control timing). Close()
// then marks closeInit and the lock is released, so reconnectChannel() must
// re-check closeInit immediately after acquiring the lock and abort, rather
// than proceeding into its retry loop while Close() waits behind it for no
// reason. See Connection.Reconnect() for the analogous connection-level
// race.
func TestReconnectChannelAbortsWhenCloseWonTheRace(t *testing.T) {
	conn := &Connection{
		channels:  make(map[uint16]*Channel),
		lifeCycle: newLifeCycle(),
		Config: Config{
			Recovery: &Recovery{
				ReconnectionConfig: &ReconnectionConfig{
					MaxRetryCount: 5,
					RetryInterval: time.Millisecond,
				},
			},
		},
	}
	conn.lifeCycle.SetState(StateOpen, nil)

	ch := &Channel{
		connection: conn,
		id:         1,
		lifeCycle:  newLifeCycle(),
	}
	conn.channels[ch.id] = ch
	ch.lifeCycle.SetState(StateOpen, nil)
	ch.closed.Store(true) // simulate: broker already closed this channel

	// Hold ch.reconnecting ourselves so reconnectChannel() (started below)
	// passes its top IsRecoveryEnabled() check (closeInit is still false)
	// and then blocks waiting for this same lock.
	ch.reconnecting.Lock()

	reconnectDone := make(chan error, 1)
	go func() {
		_, err := ch.reconnectChannel()
		reconnectDone <- err
	}()

	// Give the goroutine time to pass the top check and start blocking on
	// ch.reconnecting.
	time.Sleep(100 * time.Millisecond)

	// Simulate Close() winning the race: mark closeInit while
	// reconnectChannel() is still blocked waiting for the lock we hold.
	ch.closeInit.Store(true)

	// Release the lock — reconnectChannel() can now proceed and must
	// re-check closeInit immediately.
	ch.reconnecting.Unlock()

	select {
	case err := <-reconnectDone:
		if err != ErrClosed {
			t.Fatalf("expected ErrClosed, got %v", err)
		}
		// ch.lifeCycle.SetState(StateReconnecting, ...) only happens after
		// the closeInit re-check, i.e. only if reconnectChannel() proceeded
		// into the retry loop. Seeing anything other than the StateOpen we
		// set above means it didn't bail out where we expect.
		if state := ch.lifeCycle.State(); state != StateOpen {
			t.Fatalf("expected lifecycle state to remain StateOpen (reconnectChannel() should not have touched it), got %v", state)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("reconnectChannel() did not return within 2s — it did not abort on closeInit and is stuck in its retry loop")
	}
}

func TestDeliveryTagOffsetAcrossSessions(t *testing.T) {
	t.Parallel()

	ch := newChannel(nil, 1)
	resetState := func() {
		ch.destructorM.Lock()
		defer ch.destructorM.Unlock()
		ch.m.Lock()
		defer ch.m.Unlock()
		ch.resetState()
	}

	for _, tag := range []uint64{1, 3, 2} {
		if got := ch.adjustDeliveryTag(tag); got != tag {
			t.Fatalf("first session: adjustDeliveryTag(%d) = %d, want %d", tag, got, tag)
		}
	}

	resetState()
	if got := ch.adjustDeliveryTag(1); got != 4 {
		t.Fatalf("second session: adjustDeliveryTag(1) = %d, want 4", got)
	}
	if got := ch.adjustDeliveryTag(2); got != 5 {
		t.Fatalf("second session: adjustDeliveryTag(2) = %d, want 5", got)
	}

	// A session that received no deliveries, such as a failed reopen attempt,
	// must not move the offset.
	resetState()
	resetState()
	if got := ch.deliveryTagOffset.Load(); got != 5 {
		t.Fatalf("offset after empty sessions = %d, want 5", got)
	}

	for _, tc := range []struct {
		tag   uint64
		want  uint64
		valid bool
	}{
		{tag: 0, want: 0, valid: true},
		{tag: 1, valid: false},
		{tag: 5, valid: false},
		{tag: 6, want: 1, valid: true},
		{tag: 9, want: 4, valid: true},
	} {
		got, ok := ch.wireDeliveryTag(tc.tag)
		if ok != tc.valid || got != tc.want {
			t.Errorf("wireDeliveryTag(%d) = (%d, %v), want (%d, %v)", tc.tag, got, ok, tc.want, tc.valid)
		}
	}
}

func TestAcknowledgementsDropStaleDeliveryTags(t *testing.T) {
	const consumerTag = "consumer-tag"

	rwc, srv := newSession(t)
	t.Cleanup(func() { rwc.Close() })

	srvDone := make(chan struct{})
	go func() {
		defer close(srvDone)
		srv.connectionOpen()
		srv.channelOpen(1)

		srv.recv(1, &basicConsume{})
		srv.send(1, &basicConsumeOk{ConsumerTag: consumerTag})
		srv.send(1, &basicDeliver{ConsumerTag: consumerTag, DeliveryTag: 1})

		srv.recv(1, &basicGet{})
		srv.send(1, &basicGetOk{DeliveryTag: 2})

		// Stale tags send nothing, so only these frames arrive, in order.
		for _, want := range []message{
			&basicAck{DeliveryTag: 2, Multiple: true},
			&basicNack{DeliveryTag: 1, Multiple: true, Requeue: true},
			&basicAck{DeliveryTag: 0, Multiple: true},
			&basicReject{DeliveryTag: 1},
		} {
			got := srv.recv(1, reflect.New(reflect.TypeOf(want).Elem()).Interface().(message))
			if !reflect.DeepEqual(got, want) {
				t.Errorf("server received %#v, want %#v", got, want)
			}
		}

		srv.connectionClose()
	}()

	c, err := Open(rwc, defaultConfig())
	if err != nil {
		t.Fatalf("could not create connection: %v", err)
	}
	ch, err := c.Channel()
	if err != nil {
		t.Fatalf("could not open channel: %v", err)
	}

	// Simulate a channel that has recovered after a first session whose
	// highest delivery tag was 3.
	ch.deliveryTagOffset.Store(3)

	deliveries, err := ch.Consume("queue", consumerTag, false, false, false, false, nil)
	if err != nil {
		t.Fatalf("consume: %v", err)
	}
	select {
	case d := <-deliveries:
		if d.DeliveryTag != 4 {
			t.Fatalf("consumed delivery tag = %d, want 4", d.DeliveryTag)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timeout waiting for delivery")
	}
	msg, ok, err := ch.Get("queue", false)
	if err != nil || !ok {
		t.Fatalf("get: ok=%v err=%v", ok, err)
	}
	if msg.DeliveryTag != 5 {
		t.Fatalf("get delivery tag = %d, want 5", msg.DeliveryTag)
	}

	calls := []struct {
		name string
		call func() error
	}{
		{"stale Ack multiple at offset", func() error { return ch.Ack(3, true) }},
		{"stale Ack", func() error { return ch.Ack(1, false) }},
		{"Ack multiple", func() error { return ch.Ack(5, true) }},
		{"stale Nack multiple", func() error { return ch.Nack(2, true, true) }},
		{"Nack multiple", func() error { return ch.Nack(4, true, true) }},
		{"Ack all outstanding", func() error { return ch.Ack(0, true) }},
		{"stale Reject", func() error { return ch.Reject(3, false) }},
		{"Reject", func() error { return ch.Reject(4, false) }},
	}
	for _, tc := range calls {
		if err := tc.call(); err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
	}

	if err := c.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if err := ch.Ack(3, false); err != ErrClosed {
		t.Fatalf("stale Ack on closed channel = %v, want ErrClosed", err)
	}
	select {
	case <-srvDone:
	case <-time.After(5 * time.Second):
		t.Fatal("timeout waiting for the server to finish")
	}
}

func (ch *Channel) receiveBodyForTest(size int, frames ...[]byte) []byte {
	ch.recvMethod(&methodFrame{Method: &basicGetOk{}})
	ch.recvHeader(&headerFrame{Size: uint64(size)})
	for _, body := range frames {
		ch.recvContent(&bodyFrame{Body: body})
	}
	return (<-ch.rpc).(*basicGetOk).Body
}

func TestRecvContentBodyOwnership(t *testing.T) {
	ch := newChannel(&Connection{}, 1)
	ch.rpc = make(chan message, 1)
	single := []byte("single frame")
	got := ch.receiveBodyForTest(len(single), single)
	if len(got) != len(single) || &got[0] != &single[0] {
		t.Fatal("copied a complete body frame")
	}

	a := bytes.Repeat([]byte("a"), defaultFrameSize-frameHeaderSize)
	b := bytes.Repeat([]byte("b"), readAllocChunk)
	parts := [][]byte{a, b, []byte("tail"), a, []byte("end")}
	want := bytes.Join(parts, nil)
	multi := ch.receiveBodyForTest(len(want), parts...)
	ch.receiveBodyForTest(0)
	if !bytes.Equal(multi, want) || string(got) != "single frame" {
		t.Fatal("delivery contents changed")
	}
}

func TestRecvContentInterruptedBody(t *testing.T) {
	ch := newChannel(&Connection{}, 1)
	ch.rpc = make(chan message, 1)
	ch.recvMethod(&methodFrame{Method: &basicGetOk{}})
	ch.recvHeader(&headerFrame{Size: math.MaxUint64})
	ch.recvContent(&bodyFrame{Body: make([]byte, readAllocChunk)})
	ch.recvContent(&bodyFrame{Body: make([]byte, readAllocChunk)})
	ch.recvContent(&methodFrame{Method: &basicGetOk{}})
	ch.recvHeader(&headerFrame{Size: 3})
	ch.recvContent(&bodyFrame{Body: []byte("new")})
	if got := (<-ch.rpc).(*basicGetOk).Body; string(got) != "new" {
		t.Fatalf("interrupted message leaked into next delivery: %d bytes", len(got))
	}
}

func BenchmarkRecvContentSingleFrame(b *testing.B) {
	ch := newChannel(&Connection{}, 1)
	ch.rpc = make(chan message, 1)
	body := make([]byte, 4096)
	b.SetBytes(int64(len(body)))
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		ch.receiveBodyForTest(len(body), body)
	}
}

func BenchmarkRecvContentMultiFrame(b *testing.B) {
	ch := newChannel(&Connection{}, 1)
	ch.rpc = make(chan message, 1)
	frames := make([][]byte, 8)
	for i := range frames {
		frames[i] = make([]byte, defaultFrameSize-frameHeaderSize)
	}
	size := len(frames) * len(frames[0])
	b.SetBytes(int64(size))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ch.receiveBodyForTest(size, frames...)
	}
}
