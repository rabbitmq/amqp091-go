// Copyright (c) 2026 Broadcom. All Rights Reserved.
// The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.

//go:build integration

package amqp091

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rabbitmq/amqp091-go/internal/utils"
)

// TestConnectionRecoveryPublish tests the connection recovery for publish.
func TestConnectionRecoveryPublish(t *testing.T) {
	connectionName := "test-connection-recovery-publish"
	// Create a connection with Recovery
	properties := NewConnectionProperties()
	properties.SetClientConnectionName(connectionName)
	conn, err := DialConfig(amqpURL, Config{
		Recovery:   &Recovery{},
		Locale:     defaultLocale,
		Properties: properties,
	})
	if err != nil {
		t.Fatalf("DialConfig failed: %v", err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		t.Fatalf("Channel creation failed: %v", err)
	}
	defer ch.Close()

	exchangeName := "recovery_exchange"
	err = ch.ExchangeDeclare(
		exchangeName, // name
		"direct",     // type
		false,        // durable
		true,         // auto-delete
		false,        // internal
		false,        // no-wait
		nil,          // arguments
	)
	if err != nil {
		t.Fatalf("ExchangeDeclare failed: %v", err)
	}
	defer func() {
		_ = ch.ExchangeDelete(exchangeName, false, false)
	}()

	queueName := "recovery_publish_queue"
	_, err = ch.QueueDeclare(
		queueName, // name
		true,      // durable
		false,     // auto-delete
		false,     // exclusive
		false,     // no-wait
		nil,       // arguments
	)
	if err != nil {
		t.Fatalf("QueueDeclare failed: %v", err)
	}
	defer func() {
		_, _ = ch.QueueDelete(queueName, false, false, false)
	}()

	routingKey := "recovery_routing_key"
	err = ch.QueueBind(
		queueName,
		routingKey,
		exchangeName,
		false,
		nil,
	)
	if err != nil {
		t.Fatalf("QueueBind failed: %v", err)
	}

	// Publish message on the given channel
	preRecoveryMessage := "hello recovery 1"
	err = ch.PublishWithContext(
		context.Background(),
		exchangeName,
		routingKey,
		false,
		false,
		Publishing{
			ContentType: "text/plain",
			Body:        []byte(preRecoveryMessage),
		},
	)
	if err != nil {
		t.Fatalf("Publish pre-recovery message failed: %v", err)
	}
	t.Logf("Published message pre-recovery: %s", preRecoveryMessage)

	// Consume message on the given channel
	msgs, err := ch.Consume(
		queueName,
		"recovery_publish_consumer", // consumer tag
		true,                        // autoAck
		false,                       // exclusive
		false,                       // noLocal
		false,                       // noWait
		nil,                         // args
	)
	if err != nil {
		t.Fatalf("Consume failed: %v", err)
	}

	select {
	case d, ok := <-msgs:
		if !ok {
			t.Fatalf("Consume channel closed prematurely")
		}
		if string(d.Body) != preRecoveryMessage {
			t.Fatalf("Expected message '%s', got: %s", preRecoveryMessage, string(d.Body))
		}
		t.Logf("Received message pre-recovery: %s", string(d.Body))
	case <-time.After(5 * time.Second):
		t.Fatalf("Timeout waiting for receive message pre-recovery: %s", preRecoveryMessage)
	}

	// Register with connection for NotifyStateChange
	stateChanged := make(chan *StateChanged, 10)
	conn.NotifyStateChange(stateChanged)

	// Register with channel for NotifyStateChange
	chanStateChanged := make(chan *StateChanged, 10)
	ch.NotifyStateChange(chanStateChanged)

	// Call Http API to close the current connection
	dropConnection(t, connectionName)

	// Wait for connection to be open
	waitForConnectionOpen(t, stateChanged)

	// Verify channel state change notification is received and is reconnecting, followed by open
	waitForChannelOpen(t, chanStateChanged)

	// Verify Publish message on the given channel post-recovery.
	postRecoveryMessage := "hello recovery 2"
	err = ch.PublishWithContext(
		context.Background(),
		exchangeName,
		routingKey,
		false,
		false,
		Publishing{
			ContentType: "text/plain",
			Body:        []byte(postRecoveryMessage),
		},
	)
	if err != nil {
		t.Fatalf("Publish post-recovery message failed: %v", err)
	}
	t.Logf("Published message post-recovery: %s", postRecoveryMessage)

	// Verify message is received on the given channel post-recovery.
	select {
	case d, ok := <-msgs:
		if !ok {
			t.Fatalf("Consume channel closed after recovery")
		}
		if string(d.Body) != postRecoveryMessage {
			t.Fatalf("Expected message '%s', got: %s", postRecoveryMessage, string(d.Body))
		}
		t.Logf("Received message post-recovery: %s", string(d.Body))
	case <-time.After(10 * time.Second):
		t.Fatalf("Timeout waiting for receive message post-recovery: %s", postRecoveryMessage)
	}
}

// TestConnectionRecoveryConsume tests the connection recovery for consume.
func TestConnectionRecoveryConsume(t *testing.T) {
	connectionName := "test-connection-recovery-consume"
	// Create a connection with Recovery
	properties := NewConnectionProperties()
	properties.SetClientConnectionName(connectionName)
	conn, err := DialConfig(amqpURL, Config{
		Recovery:   &Recovery{},
		Locale:     defaultLocale,
		Properties: properties,
	})
	if err != nil {
		t.Fatalf("DialConfig failed: %v", err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		t.Fatalf("Channel creation failed: %v", err)
	}
	defer ch.Close()

	queueName := "recovery_consume_test_queue"
	_, err = ch.QueueDeclare(
		queueName, // name
		true,      // durable
		false,     // auto-delete
		false,     // exclusive
		false,     // no-wait
		nil,       // arguments
	)
	if err != nil {
		t.Fatalf("QueueDeclare failed: %v", err)
	}
	defer func() {
		_, _ = ch.QueueDelete(queueName, false, false, false)
	}()

	// Create Consumer with auto-ack false
	msgs, err := ch.Consume(
		queueName,
		"consume-recovery-test",
		false, // autoAck = false
		false, // exclusive
		false, // noLocal
		false, // noWait
		nil,   // args
	)
	if err != nil {
		t.Fatalf("Consume failed: %v", err)
	}

	// Publish a message on the channel.
	err = ch.PublishWithContext(
		context.Background(),
		"",        // exchange
		queueName, // routing key = queue name
		false,
		false,
		Publishing{
			ContentType: "text/plain",
			Body:        []byte("hello recovery consume"),
		},
	)
	if err != nil {
		t.Fatalf("Publish failed: %v", err)
	}

	// Consume message and do not send ack.
	select {
	case msg, ok := <-msgs:
		if !ok {
			t.Fatalf("Consume channel closed prematurely")
		}
		if string(msg.Body) != "hello recovery consume" {
			t.Fatalf("Expected message 'hello recovery consume', got: %s", string(msg.Body))
		}
		t.Logf("Received message pre-recovery: %s (Redelivered: %t). Intentional no ACK.", string(msg.Body), msg.Redelivered)
	case <-time.After(5 * time.Second):
		t.Fatalf("Timeout waiting for message delivery pre-recovery")
	}

	// Register with connection for NotifyStateChange
	stateChanged := make(chan *StateChanged, 10)
	conn.NotifyStateChange(stateChanged)

	// Register with channel for NotifyStateChange
	chanStateChanged := make(chan *StateChanged, 10)
	ch.NotifyStateChange(chanStateChanged)

	// Drop the connection
	dropConnection(t, connectionName)

	// Wait for connection to recover using connection.NotifyStateChange like before
	waitForConnectionOpen(t, stateChanged)

	// Wait for channel to recover using channel.NotifyStateChange like before
	waitForChannelOpen(t, chanStateChanged)

	// Confirm original message is received by the consumer and ack true.
	select {
	case msg, ok := <-msgs:
		if !ok {
			t.Fatalf("Consume channel closed after recovery")
		}
		if string(msg.Body) != "hello recovery consume" {
			t.Fatalf("Expected message 'hello recovery consume', got: %s", string(msg.Body))
		}
		t.Logf("Received message post-recovery: %s (Redelivered: %t). Sending ACK.", string(msg.Body), msg.Redelivered)

		err = msg.Ack(false)
		if err != nil {
			t.Fatalf("Acking redelivered message post-recovery failed: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("Timeout waiting for message redelivery post-recovery")
	}
}

// TestConnectionRecoveryCustomSASLPlainAuth is a follow-up to the fix for
// https://github.com/rabbitmq/amqp091-go/issues/387: Reconnect() must reuse
// the Authentication the caller explicitly configured via Config.SASL, not
// re-derive credentials from the connection URL on every retry.
//
// The dial URL below carries the right username but a deliberately wrong
// password, while the real password is supplied only through Config.SASL.
// The initial connect succeeds because openStart authenticates from
// Config.SASL, never from the URL. If Reconnect() ever fell back to
// re-deriving SASL from this URL, the reconnect attempt would authenticate
// with the wrong password and fail; with the fix, SASL is restored from the
// caller-provided clone and reconnect succeeds.
func TestConnectionRecoveryCustomSASLPlainAuth(t *testing.T) {
	connectionName := "test-connection-recovery-custom-sasl"

	parsedURL, err := url.Parse(amqpURL)
	if err != nil {
		t.Fatalf("failed to parse amqpURL: %v", err)
	}
	realUsername := parsedURL.User.Username()
	realPassword, _ := parsedURL.User.Password()

	parsedURL.User = url.UserPassword(realUsername, "wrong-"+realPassword)
	urlWithWrongPassword := parsedURL.String()

	properties := NewConnectionProperties()
	properties.SetClientConnectionName(connectionName)
	conn, err := DialConfig(urlWithWrongPassword, Config{
		SASL:       []Authentication{&PlainAuth{Username: realUsername, Password: realPassword}},
		Recovery:   &Recovery{},
		Locale:     defaultLocale,
		Properties: properties,
	})
	if err != nil {
		t.Fatalf("DialConfig failed: %v", err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		t.Fatalf("Channel creation failed: %v", err)
	}
	defer ch.Close()

	queueName := "recovery_custom_sasl_queue"
	_, err = ch.QueueDeclare(
		queueName, // name
		true,      // durable
		false,     // auto-delete
		false,     // exclusive
		false,     // no-wait
		nil,       // arguments
	)
	if err != nil {
		t.Fatalf("QueueDeclare failed: %v", err)
	}
	defer func() {
		_, _ = ch.QueueDelete(queueName, false, false, false)
	}()

	msgs, err := ch.Consume(
		queueName,
		"recovery_custom_sasl_consumer", // consumer tag
		true,                            // autoAck
		false,                           // exclusive
		false,                           // noLocal
		false,                           // noWait
		nil,                             // args
	)
	if err != nil {
		t.Fatalf("Consume failed: %v", err)
	}

	// Publish and receive a message pre-recovery.
	preRecoveryMessage := "hello custom sasl recovery 1"
	err = ch.PublishWithContext(
		context.Background(),
		"",        // exchange
		queueName, // routing key = queue name
		false,
		false,
		Publishing{
			ContentType: "text/plain",
			Body:        []byte(preRecoveryMessage),
		},
	)
	if err != nil {
		t.Fatalf("Publish pre-recovery message failed: %v", err)
	}
	t.Logf("Published message pre-recovery: %s", preRecoveryMessage)

	select {
	case d, ok := <-msgs:
		if !ok {
			t.Fatalf("Consume channel closed prematurely")
		}
		if string(d.Body) != preRecoveryMessage {
			t.Fatalf("Expected message '%s', got: %s", preRecoveryMessage, string(d.Body))
		}
		t.Logf("Received message pre-recovery: %s", string(d.Body))
	case <-time.After(5 * time.Second):
		t.Fatalf("Timeout waiting for receive message pre-recovery: %s", preRecoveryMessage)
	}

	stateChanged := make(chan *StateChanged, 10)
	conn.NotifyStateChange(stateChanged)

	chanStateChanged := make(chan *StateChanged, 10)
	ch.NotifyStateChange(chanStateChanged)

	dropConnection(t, connectionName)

	// Wait for connection to reconnect. This requires the real password
	// supplied via Config.SASL to be honored during recovery.
	waitForConnectionOpen(t, stateChanged)

	// Verify channel state change notification is received and is reconnecting, followed by open
	waitForChannelOpen(t, chanStateChanged)

	// Verify Publish and receive a message post-recovery, proving the
	// connection is fully usable again with the same custom SASL credentials.
	postRecoveryMessage := "hello custom sasl recovery 2"
	err = ch.PublishWithContext(
		context.Background(),
		"",
		queueName,
		false,
		false,
		Publishing{
			ContentType: "text/plain",
			Body:        []byte(postRecoveryMessage),
		},
	)
	if err != nil {
		t.Fatalf("Publish post-recovery message failed: %v", err)
	}
	t.Logf("Published message post-recovery: %s", postRecoveryMessage)

	select {
	case d, ok := <-msgs:
		if !ok {
			t.Fatalf("Consume channel closed after recovery")
		}
		if string(d.Body) != postRecoveryMessage {
			t.Fatalf("Expected message '%s', got: %s", postRecoveryMessage, string(d.Body))
		}
		t.Logf("Received message post-recovery: %s", string(d.Body))
	case <-time.After(10 * time.Second):
		t.Fatalf("Timeout waiting for receive message post-recovery: %s", postRecoveryMessage)
	}
}

// waitFor retries condition until it returns nil. Once timeout elapses, even
// during an attempt, it fails the test with the last attempt's error. condition
// runs on another goroutine, so it must not use t.
func waitFor(t *testing.T, timeout time.Duration, what string, condition func() error) {
	t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	lastErr := errors.New("the first attempt did not return")
	for {
		attempt := make(chan error, 1)
		go func() { attempt <- condition() }()
		select {
		case lastErr = <-attempt:
			if lastErr == nil {
				return
			}
		case <-timer.C:
			// Let a slow attempt finish before the test's deferred cleanup runs.
			select {
			case err := <-attempt:
				if err == nil {
					return
				}
				lastErr = err
			case <-time.After(5 * time.Second):
			}
			t.Fatalf("Timed out after %v waiting for %s: %v", timeout, what, lastErr)
		}
		select {
		case <-time.After(200 * time.Millisecond):
		case <-timer.C:
			t.Fatalf("Timed out after %v waiting for %s: %v", timeout, what, lastErr)
		}
	}
}

func dropConnection(t *testing.T, name string) {
	var targetConnName string
	loopDeadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(loopDeadline) {
		connection, err := utils.GetConnectionByName(name)
		if err != nil {
			t.Logf("Failure getting connection by name (will retry): %v", err)
			time.Sleep(2 * time.Second)
			continue
		}
		targetConnName = connection.Name
		break
	}

	if targetConnName == "" {
		conns, _ := utils.Connections()
		t.Fatalf("Could not find connection by name: %s in connections: %+v", name, conns)
	}

	t.Logf("Dropping connection: %s", targetConnName)
	err := utils.DropConnection(url.PathEscape(targetConnName), "15672")
	if err != nil {
		t.Fatalf("DropConnection failed: %v", err)
	}
}

// waitForEntityAbsent retries a passive declare, on a new channel each time,
// until the broker reports the entity as not found. Exclusive and auto-delete
// queues, and auto-delete exchanges that lose their last binding, can still be
// found for a short time after the event that deletes them.
func waitForEntityAbsent(t *testing.T, conn *Connection, name string, passiveDeclare func(*Channel) error) {
	t.Helper()
	waitFor(t, 10*time.Second, name+" to be absent", func() error {
		ch, err := conn.Channel()
		if err != nil {
			return err
		}
		defer func() { _ = ch.Close() }()
		err = passiveDeclare(ch)
		if err == nil {
			return errors.New("it still exists")
		}
		if amqpErr, ok := err.(*Error); ok && amqpErr.Code == NotFound {
			return nil
		}
		return err
	})
	t.Logf("Confirmed %s is absent", name)
}

func waitForConnectionOpen(t *testing.T, stateChanged chan *StateChanged) {
	var connReconnectingSeen bool
	var connOpenSeen bool
	for !connOpenSeen {
		select {
		case sc := <-stateChanged:
			t.Logf("Connection state changed: %s", sc)
			if sc.To == StateReconnecting {
				connReconnectingSeen = true
			}
			if sc.To == StateOpen {
				connOpenSeen = true
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("Timeout waiting for connection recovery state changes. Reconnecting seen: %t, Open seen: %t", connReconnectingSeen, connOpenSeen)
		}
	}
}

func waitForChannelOpen(t *testing.T, chanStateChanged chan *StateChanged) {
	var chanReconnectingSeen bool
	var chanOpenSeen bool

	for !chanOpenSeen {
		select {
		case sc := <-chanStateChanged:
			t.Logf("Channel state changed: %s", sc)
			if sc.To == StateReconnecting {
				chanReconnectingSeen = true
			}
			if sc.To == StateOpen {
				chanOpenSeen = true
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("Timeout waiting for channel recovery state changes. Reconnecting seen: %t, Open seen: %t", chanReconnectingSeen, chanOpenSeen)
		}
	}
}

func waitForStateChangeClose(t *testing.T, ch chan *StateChanged, name, listenerName string) {
	done := make(chan struct{})
	go func() {
		for range ch {
		}
		close(done)
	}()
	select {
	case <-done:
		t.Logf("State change channel for %s %s cleanly closed", name, listenerName)
	case <-time.After(5 * time.Second):
		t.Fatalf("Timeout waiting for state change channel for %s %s to close", name, listenerName)
	}
}

// TestConnectionRecoveryChannelIDReservation verifies that after connection recovery,
// the allocator correctly reserves the IDs of recovered channels, and subsequently
// opened channels do not conflict with the recovered channel's ID.
func TestConnectionRecoveryChannelIDReservation(t *testing.T) {
	connectionName := "test-channel-id-reservation-recovery"
	properties := NewConnectionProperties()
	properties.SetClientConnectionName(connectionName)
	conn, err := DialConfig(amqpURL, Config{
		Recovery:   &Recovery{},
		Locale:     defaultLocale,
		Properties: properties,
	})
	if err != nil {
		t.Fatalf("DialConfig failed: %v", err)
	}
	defer conn.Close()

	// Open channels 1, 2, 3, 4
	ch1, err := conn.Channel()
	if err != nil {
		t.Fatalf("Channel 1 creation failed: %v", err)
	}
	defer ch1.Close()

	ch2, err := conn.Channel()
	if err != nil {
		t.Fatalf("Channel 2 creation failed: %v", err)
	}
	defer ch2.Close()

	ch3, err := conn.Channel()
	if err != nil {
		t.Fatalf("Channel 3 creation failed: %v", err)
	}
	defer ch3.Close()

	ch4, err := conn.Channel()
	if err != nil {
		t.Fatalf("Channel 4 creation failed: %v", err)
	}
	defer ch4.Close()

	id1, id2, id3, id4 := ch1.id, ch2.id, ch3.id, ch4.id
	t.Logf("Opened channels with IDs: %d, %d, %d, %d", id1, id2, id3, id4)

	// Close channels 2 and 4
	if err := ch2.Close(); err != nil {
		t.Fatalf("Failed to close channel 2: %v", err)
	}
	if err := ch4.Close(); err != nil {
		t.Fatalf("Failed to close channel 4: %v", err)
	}
	t.Logf("Closed channels with IDs: %d, %d", id2, id4)

	// Register for NotifyStateChange
	stateChanged := make(chan *StateChanged, 10)
	conn.NotifyStateChange(stateChanged)

	chanStateChanged1 := make(chan *StateChanged, 10)
	ch1.NotifyStateChange(chanStateChanged1)

	chanStateChanged3 := make(chan *StateChanged, 10)
	ch3.NotifyStateChange(chanStateChanged3)

	// Drop connection
	dropConnection(t, connectionName)

	// Wait for connection and channel recovery
	waitForConnectionOpen(t, stateChanged)
	waitForChannelOpen(t, chanStateChanged1)
	waitForChannelOpen(t, chanStateChanged3)

	// Verify channel IDs are reserved in the connection allocator
	conn.m.Lock()
	if conn.allocator == nil {
		conn.m.Unlock()
		t.Fatalf("Expected allocator to be initialized post-recovery")
	}
	isReserved1 := conn.allocator.reserved(int(id1))
	isReserved3 := conn.allocator.reserved(int(id3))
	isReserved2 := conn.allocator.reserved(int(id2))
	isReserved4 := conn.allocator.reserved(int(id4))
	conn.m.Unlock()

	if !isReserved1 {
		t.Fatalf("Expected recovered channel ID %d to be reserved in the allocator", id1)
	}
	if !isReserved3 {
		t.Fatalf("Expected recovered channel ID %d to be reserved in the allocator", id3)
	}
	if isReserved2 {
		t.Fatalf("Expected closed channel ID %d to NOT be reserved in the allocator", id2)
	}
	if isReserved4 {
		t.Fatalf("Expected closed channel ID %d to NOT be reserved in the allocator", id4)
	}
	t.Logf("Verified channel IDs %d and %d are correctly reserved, and %d and %d are free in the allocator", id1, id3, id2, id4)

	// Churn open channels post-recovery and verify they don't conflict with the recovered channel IDs
	var activeChannels []*Channel
	for i := 0; i < 5; i++ {
		ch, err := conn.Channel()
		if err != nil {
			t.Fatalf("Failed to create channel during churn at iteration %d: %v", i, err)
		}
		activeChannels = append(activeChannels, ch)
		t.Logf("Opened new channel with ID: %d", ch.id)

		if ch.id == id1 || ch.id == id3 {
			t.Fatalf("Conflict detected! New channel allocated with recovered channel ID: %d", ch.id)
		}
	}

	// Close the churned channels
	for _, ch := range activeChannels {
		ch.Close()
	}
}

// TestConnectionRecoveryLifeCycleNotifyStateChange tests that state change listener channels
// are cleanly closed when connection or channels are closed.
func TestConnectionRecoveryLifeCycleNotifyStateChange(t *testing.T) {
	connectionName := "test-connection-recovery-lifecycle-notify-state-change"
	// Create a connection with Recovery
	properties := NewConnectionProperties()
	properties.SetClientConnectionName(connectionName)
	conn, err := DialConfig(amqpURL, Config{
		Recovery:   &Recovery{},
		Locale:     defaultLocale,
		Properties: properties,
	})
	if err != nil {
		t.Fatalf("DialConfig failed: %v", err)
	}
	defer conn.Close()

	ch1Name := "channel 1"
	ch1, err := conn.Channel()
	if err != nil {
		t.Fatalf("%s creation failed: %v", ch1Name, err)
	}
	defer ch1.Close()

	ch2Name := "channel 2"
	ch2, err := conn.Channel()
	if err != nil {
		t.Fatalf("%s creation failed: %v", ch2Name, err)
	}
	defer ch2.Close()

	// Register state change notifications on connection and channels
	stateChanged := make(chan *StateChanged, 10)
	conn.NotifyStateChange(stateChanged)

	chanStateChanged11 := make(chan *StateChanged, 10)
	ch1.NotifyStateChange(chanStateChanged11)

	// Register one more listener for channel 1
	chanStateChanged12 := make(chan *StateChanged, 10)
	ch1.NotifyStateChange(chanStateChanged12)

	chanStateChanged21 := make(chan *StateChanged, 10)
	ch2.NotifyStateChange(chanStateChanged21)

	// Register one more listener for channel 2
	chanStateChanged22 := make(chan *StateChanged, 10)
	ch2.NotifyStateChange(chanStateChanged22)

	// Drop connection
	dropConnection(t, connectionName)

	// Wait for connection and channels to recover
	waitForConnectionOpen(t, stateChanged)
	waitForChannelOpen(t, chanStateChanged11)
	waitForChannelOpen(t, chanStateChanged21)

	// Close channels
	if err := ch1.Close(); err != nil {
		t.Fatalf("Failed to close %s: %v", ch1Name, err)
	}
	if err := ch2.Close(); err != nil {
		t.Fatalf("Failed to close %s: %v", ch2Name, err)
	}

	// Verify channel 1 listener 1 is cleanly closed within a timeout
	waitForStateChangeClose(t, chanStateChanged11, ch1Name, "listener 1")

	// Verify channel 1 listener 2 is cleanly closed within a timeout
	waitForStateChangeClose(t, chanStateChanged12, ch1Name, "listener 2")

	// Verify channel 2 listener is cleanly closed within a timeout
	waitForStateChangeClose(t, chanStateChanged21, ch2Name, "listener 1")

	// Verify channel 2 listener 2 is cleanly closed within a timeout
	waitForStateChangeClose(t, chanStateChanged22, ch2Name, "listener 2")

	// Close connection
	if err := conn.Close(); err != nil {
		t.Fatalf("Failed to close %s: %v", connectionName, err)
	}

	// Verify connection listener is cleanly closed within a timeout
	waitForStateChangeClose(t, stateChanged, connectionName, "listener 1")
}

// TestConnectionRecoveryCancelInterrupt tests that connection and channel recovery cancel events
// are received when the connection or channel is closed during an active recovery process.
func TestConnectionRecoveryCancelInterrupt(t *testing.T) {
	connectionName := "test-connection-recovery-cancel-interrupt"
	properties := NewConnectionProperties()
	properties.SetClientConnectionName(connectionName)
	conn, err := DialConfig(amqpURL, Config{
		Recovery: &Recovery{
			ReconnectionConfig: &ReconnectionConfig{
				MaxRetryCount: 5,
				RetryInterval: 5 * time.Second,
			},
		},
		Locale:     defaultLocale,
		Properties: properties,
	})
	if err != nil {
		t.Fatalf("DialConfig failed: %v", err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		t.Fatalf("Channel creation failed: %v", err)
	}
	defer ch.Close()

	// 1. Register for NotifyRecoveryCancel on connection and channel
	connCancelCh := conn.NotifyRecoveryCancel(make(chan struct{}))
	chCancelCh := ch.NotifyRecoveryCancel(make(chan struct{}))

	// Register state change notifications on connection and channel
	connStateCh := make(chan *StateChanged, 10)
	conn.NotifyStateChange(connStateCh)

	chanStateCh := make(chan *StateChanged, 10)
	ch.NotifyStateChange(chanStateCh)

	// 2. Drop connection
	dropConnection(t, connectionName)

	// 3. Wait for status to change to Reconnecting for both connection and channel
	var connReconnectingSeen bool
	var chanReconnectingSeen bool

	timeout := time.After(10 * time.Second)
	for !connReconnectingSeen || !chanReconnectingSeen {
		select {
		case sc := <-connStateCh:
			t.Logf("Connection state changed: %s", sc)
			if sc.To == StateReconnecting {
				connReconnectingSeen = true
			}
		case sc := <-chanStateCh:
			t.Logf("Channel state changed: %s", sc)
			if sc.To == StateReconnecting {
				chanReconnectingSeen = true
			}
		case <-timeout:
			t.Fatalf("Timeout waiting for connection and channel to enter Reconnecting state")
		}
	}

	// 4. Close channel
	t.Log("Closing channel during recovery to trigger abort...")
	if err := ch.Close(); err != nil {
		t.Fatalf("Channel Close failed: %v", err)
	}

	// 5. Close connection
	t.Log("Closing connection during recovery to trigger abort...")
	if err := conn.Close(); err != nil {
		t.Fatalf("Connection Close failed: %v", err)
	}

	// 6. Verify immediately recovery is terminated and event is received on NotifyRecoveryCancel channel
	select {
	case <-chCancelCh:
		t.Log("Channel recovery cancel event received successfully")
	case <-time.After(2 * time.Second):
		t.Error("Timeout waiting for channel recovery cancel event")
	}

	select {
	case <-connCancelCh:
		t.Log("Connection recovery cancel event received successfully")
	case <-time.After(2 * time.Second):
		t.Error("Timeout waiting for connection recovery cancel event")
	}

	// 7. Verify state changed to Closed
	var connClosedSeen bool
	var chanClosedSeen bool

	timeout = time.After(2 * time.Second)
	for !connClosedSeen || !chanClosedSeen {
		select {
		case sc, ok := <-connStateCh:
			if !ok {
				connClosedSeen = true
				continue
			}
			t.Logf("Connection state changed post-close: %s", sc)
			if sc.To == StateClosed {
				connClosedSeen = true
			}
		case sc, ok := <-chanStateCh:
			if !ok {
				chanClosedSeen = true
				continue
			}
			t.Logf("Channel state changed post-close: %s", sc)
			if sc.To == StateClosed {
				chanClosedSeen = true
			}
		case <-timeout:
			t.Fatalf("Timeout waiting for connection and channel state to change to Closed. connClosedSeen=%t, chanClosedSeen=%t", connClosedSeen, chanClosedSeen)
		}
	}
}

// TestConnectionRecoveryExclusiveQueue tests recovery of a transient exclusive queue with server generated name,
// an auto-delete exchange, and its binding and consumer, confirming server queue name change handles properly.
func TestConnectionRecoveryExclusiveQueue(t *testing.T) {
	connectionName := "test-connection-recovery-exclusive-queue"

	// 1. DialConfig with default recovery configuration
	properties := NewConnectionProperties()
	properties.SetClientConnectionName(connectionName)
	conn, err := DialConfig(amqpURL, Config{
		Recovery:   &Recovery{},
		Locale:     defaultLocale,
		Properties: properties,
	})
	if err != nil {
		t.Fatalf("DialConfig failed: %v", err)
	}
	defer conn.Close()

	// 2. Create a channel
	ch, err := conn.Channel()
	if err != nil {
		t.Fatalf("Channel creation failed: %v", err)
	}
	defer ch.Close()

	// Create exchange non-durable auto-delete
	exchangeName := "test_recovery_exclusive_exch"
	err = ch.ExchangeDeclare(
		exchangeName, // name
		"direct",     // type
		false,        // durable
		true,         // auto-delete
		false,        // internal
		false,        // no-wait
		nil,          // arguments
	)
	if err != nil {
		t.Fatalf("ExchangeDeclare failed: %v", err)
	}
	defer func() {
		_ = ch.ExchangeDelete(exchangeName, false, false)
	}()

	// Create transient exclusive queue with server generated name
	queue, err := ch.QueueDeclare(
		"",    // name (empty for server generated)
		false, // durable (transient)
		false, // auto-delete
		true,  // exclusive
		false, // no-wait
		nil,   // arguments
	)
	if err != nil {
		t.Fatalf("QueueDeclare failed: %v", err)
	}

	preRecoveryQueueName := queue.Name
	if preRecoveryQueueName == "" {
		t.Fatalf("Expected non-empty server generated queue name")
	}

	// Bind queue to exchange
	routingKey := "test-routing-key"
	err = ch.QueueBind(
		preRecoveryQueueName, // queue
		routingKey,           // routing key
		exchangeName,         // exchange
		false,                // no-wait
		nil,                  // arguments
	)
	if err != nil {
		t.Fatalf("QueueBind failed: %v", err)
	}

	// 3. Create a consumer and start consuming the message, create publisher to publish the message
	msgs, err := ch.Consume(
		preRecoveryQueueName,
		"test-recovery-exclusive-consumer", // consumer tag
		false,                              // auto-ack
		false,                              // exclusive
		false,                              // no-local
		false,                              // no-wait
		nil,                                // args
	)
	if err != nil {
		t.Fatalf("Consume failed: %v", err)
	}

	// Publish message
	err = ch.PublishWithContext(
		context.Background(),
		exchangeName, // exchange
		routingKey,   // routing key
		false,
		false,
		Publishing{
			ContentType: "text/plain",
			Body:        []byte("hello pre-recovery"),
		},
	)
	if err != nil {
		t.Fatalf("Publish failed: %v", err)
	}

	// Read message from consumer to verify consuming works pre-recovery
	select {
	case msg, ok := <-msgs:
		if !ok {
			t.Fatalf("Consume channel closed prematurely")
		}
		if string(msg.Body) != "hello pre-recovery" {
			t.Fatalf("Expected message 'hello pre-recovery', got: %s", string(msg.Body))
		}
		t.Logf("Received message pre-recovery: %s. Acking.", string(msg.Body))
		err = msg.Ack(false)
		if err != nil {
			t.Fatalf("Ack failed: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("Timeout waiting for message pre-recovery")
	}

	// 4. Record the current topology using channel.TopologyConfiguration
	preRecoveryTopology := ch.TopologyConfiguration(true)

	// Verify old queue name was indeed recorded in pre-recovery topology
	if _, found := preRecoveryTopology.Queues[preRecoveryQueueName]; !found {
		t.Fatalf("Expected old queue name %q to be present in pre-recovery topology, but it was not", preRecoveryQueueName)
	}

	// Verify exchange was indeed recorded in pre-recovery topology
	if _, found := preRecoveryTopology.Exchanges[exchangeName]; !found {
		t.Fatalf("Expected exchange %q to be present in pre-recovery topology, but it was not", exchangeName)
	}

	// 5. Register NotifyStateChange listener
	stateChanged := make(chan *StateChanged, 10)
	conn.NotifyStateChange(stateChanged)

	chanStateChanged := make(chan *StateChanged, 10)
	ch.NotifyStateChange(chanStateChanged)

	// 6. Drop the connection
	dropConnection(t, connectionName)

	// 7. Wait for connection and channel open
	waitForConnectionOpen(t, stateChanged)
	waitForChannelOpen(t, chanStateChanged)

	// 8. Verify topology is recovered by comparing with channel.TopologyConfiguration (Note, server queue name changed is confirmed)
	// and actual queue declare passive and exchange declare passive
	postRecoveryTopology := ch.TopologyConfiguration(true)

	// Verify length of queues in topology
	if len(postRecoveryTopology.Queues) != 1 {
		t.Fatalf("Expected 1 queue in post-recovery topology, got %d", len(postRecoveryTopology.Queues))
	}

	// The old queue name should not be a key in the post-recovery topology queues
	if _, found := postRecoveryTopology.Queues[preRecoveryQueueName]; found {
		t.Fatalf("Expected old queue name %q to be removed from post-recovery topology queues, but it was found", preRecoveryQueueName)
	}

	// Get the new queue name from the map keys
	var postRecoveryQueueName string
	for name, qConfig := range postRecoveryTopology.Queues {
		postRecoveryQueueName = name
		if qConfig.DeclaredName != "" {
			t.Fatalf("Expected DeclaredName of recovered queue to be empty, got %q", qConfig.DeclaredName)
		}
		if qConfig.ActualName != postRecoveryQueueName {
			t.Fatalf("Expected ActualName of recovered queue to be %q, got %q", postRecoveryQueueName, qConfig.ActualName)
		}
	}

	if postRecoveryQueueName == "" {
		t.Fatalf("Expected recovered queue name to be non-empty")
	}

	// Confirm server queue name changed
	if postRecoveryQueueName == preRecoveryQueueName {
		t.Fatalf("Expected server generated queue name to change after recovery, but it remained %q", preRecoveryQueueName)
	}
	t.Logf("Confirmed server-generated queue name changed from %q to %q", preRecoveryQueueName, postRecoveryQueueName)

	// Verify bindings updated with new queue name.
	// We verify that we have exactly 1 binding, and it refers to the new queue name.
	if len(postRecoveryTopology.Bindings) != 1 {
		t.Fatalf("Expected exactly 1 binding in post-recovery topology, got %d", len(postRecoveryTopology.Bindings))
	}
	for _, recoveredBinding := range postRecoveryTopology.Bindings {
		if recoveredBinding.Queue != postRecoveryQueueName {
			t.Fatalf("Expected recovered binding to be for new queue name %q, got %q", postRecoveryQueueName, recoveredBinding.Queue)
		}
		if recoveredBinding.Exchange != exchangeName {
			t.Fatalf("Expected recovered binding to use exchange %q, got %q", exchangeName, recoveredBinding.Exchange)
		}
	}

	// Verify using actual queue declare passive
	_, err = ch.QueueDeclarePassive(
		postRecoveryQueueName,
		false, // durable
		false, // autoDelete
		true,  // exclusive
		false, // noWait
		nil,   // args
	)
	if err != nil {
		t.Fatalf("QueueDeclarePassive failed for recovered queue %q: %v", postRecoveryQueueName, err)
	}

	// Verify using actual exchange declare passive
	err = ch.ExchangeDeclarePassive(
		exchangeName,
		"direct",
		false, // durable
		true,  // autoDelete
		false, // internal
		false, // noWait
		nil,   // args
	)
	if err != nil {
		t.Fatalf("ExchangeDeclarePassive failed for recovered exchange %q: %v", exchangeName, err)
	}

	// 9. Verify the consumer continues receive the messages after topology recovery
	// Publish a post-recovery message
	err = ch.PublishWithContext(
		context.Background(),
		exchangeName, // exchange
		routingKey,   // routing key
		false,
		false,
		Publishing{
			ContentType: "text/plain",
			Body:        []byte("hello post-recovery"),
		},
	)
	if err != nil {
		t.Fatalf("Publish failed post-recovery: %v", err)
	}

	// Read from consumer channel
	select {
	case msg, ok := <-msgs:
		if !ok {
			t.Fatalf("Consume channel closed after recovery")
		}
		if string(msg.Body) != "hello post-recovery" {
			t.Fatalf("Expected message 'hello post-recovery', got: %s", string(msg.Body))
		}
		t.Logf("Received message post-recovery: %s. Acking.", string(msg.Body))
		err = msg.Ack(false)
		if err != nil {
			t.Fatalf("Ack failed post-recovery: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("Timeout waiting for post-recovery message")
	}
}

// TestConnectionRecoveryDeletedQueueSkip tests that when a queue is deleted,
// its tracked topology and consumers are successfully removed so that subsequent
// recovery attempts do not try to recover the deleted queue or its consumer,
// allowing the remaining queue's consumer to recover and function correctly.
func TestConnectionRecoveryDeletedQueueSkip(t *testing.T) {
	connectionName := "test-connection-recovery-deleted-queue-skip"

	// 1. Create connection with default recovery
	properties := NewConnectionProperties()
	properties.SetClientConnectionName(connectionName)
	conn, err := DialConfig(amqpURL, Config{
		Recovery:   &Recovery{},
		Locale:     defaultLocale,
		Properties: properties,
	})
	if err != nil {
		t.Fatalf("DialConfig failed: %v", err)
	}
	defer conn.Close()

	// 2. Create channel
	ch, err := conn.Channel()
	if err != nil {
		t.Fatalf("Channel creation failed: %v", err)
	}
	defer ch.Close()

	exchangeName := "test_recovery_deleted_q_exch"
	err = ch.ExchangeDeclare(
		exchangeName,
		"direct",
		false, // durable
		true,  // auto-delete
		false,
		false,
		nil,
	)
	if err != nil {
		t.Fatalf("ExchangeDeclare failed: %v", err)
	}
	defer func() {
		_ = ch.ExchangeDelete(exchangeName, false, false)
	}()

	// Declare Queue 1 and Queue 2 as transient (non-durable) and exclusive
	q1Name := "test_recovery_deleted_q1_transient"
	_, err = ch.QueueDeclare(q1Name, false, false, true, false, nil)
	if err != nil {
		t.Fatalf("QueueDeclare q1 failed: %v", err)
	}

	q2Name := "test_recovery_deleted_q2_transient"
	_, err = ch.QueueDeclare(q2Name, false, false, true, false, nil)
	if err != nil {
		t.Fatalf("QueueDeclare q2 failed: %v", err)
	}

	// Bind both queues
	err = ch.QueueBind(q1Name, "key1", exchangeName, false, nil)
	if err != nil {
		t.Fatalf("QueueBind q1 failed: %v", err)
	}
	err = ch.QueueBind(q2Name, "key2", exchangeName, false, nil)
	if err != nil {
		t.Fatalf("QueueBind q2 failed: %v", err)
	}

	// 4. Consume from both queues
	msgs1, err := ch.Consume(q1Name, "consumer-q1", false, false, false, false, nil)
	if err != nil {
		t.Fatalf("Consume q1 failed: %v", err)
	}

	msgs2, err := ch.Consume(q2Name, "consumer-q2", false, false, false, false, nil)
	if err != nil {
		t.Fatalf("Consume q2 failed: %v", err)
	}

	// 5. Delete one queue (q1Name)
	_, err = ch.QueueDelete(q1Name, false, false, false)
	if err != nil {
		t.Fatalf("QueueDelete q1 failed: %v", err)
	}

	// Ensure the consumer channel for q1 is closed due to deletion
	select {
	case _, ok := <-msgs1:
		if ok {
			t.Fatalf("Expected msg channel for deleted queue to be closed, but received a message or it remains open")
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("Timeout waiting for deleted queue's consumer channel to close")
	}

	// 6. Register state change channels to wait for recovery
	stateChanged := make(chan *StateChanged, 10)
	conn.NotifyStateChange(stateChanged)

	chanStateChanged := make(chan *StateChanged, 10)
	ch.NotifyStateChange(chanStateChanged)

	// Drop Connection
	dropConnection(t, connectionName)

	// 7. Wait for recovery
	waitForConnectionOpen(t, stateChanged)
	waitForChannelOpen(t, chanStateChanged)

	// 8. Make sure we can keep consuming from remaining queue (q2Name)
	// Publish to remaining queue
	err = ch.PublishWithContext(
		context.Background(),
		exchangeName,
		"key2",
		false,
		false,
		Publishing{
			ContentType: "text/plain",
			Body:        []byte("hello post-recovery-q2"),
		},
	)
	if err != nil {
		t.Fatalf("Publish to q2 failed post-recovery: %v", err)
	}

	// Consume and verify from q2
	select {
	case msg, ok := <-msgs2:
		if !ok {
			t.Fatalf("Consume channel for remaining queue (q2) closed after recovery")
		}
		if string(msg.Body) != "hello post-recovery-q2" {
			t.Fatalf("Expected message 'hello post-recovery-q2', got: %s", string(msg.Body))
		}
		t.Logf("Received message from q2 post-recovery: %s. Acking.", string(msg.Body))
		err = msg.Ack(false)
		if err != nil {
			t.Fatalf("Ack failed on q2 post-recovery: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("Timeout waiting for message on remaining queue (q2) post-recovery")
	}
}

// TestConnectionRecoveryTopologyOnlyTransient verifies that with TopologyRecoveryMode
// set to TopologyRecoveryOnlyTransient, only connection-scoped (transient) entities are
// recovered. An auto-delete exchange, an exclusive queue, their binding and consumer are
// restored and keep working, while a durable queue is NOT re-declared by the client.
//
// To observe that the durable queue is skipped, it is deleted out-of-band via a separate
// non-recovering connection before the drop. The test channel still tracks it, so under
// TopologyRecoveryAllEnabled it would be re-declared; under OnlyTransient it must remain
// absent.
func TestConnectionRecoveryTopologyOnlyTransient(t *testing.T) {
	connectionName := "test-connection-recovery-only-transient"

	properties := NewConnectionProperties()
	properties.SetClientConnectionName(connectionName)
	conn, err := DialConfig(amqpURL, Config{
		Recovery: &Recovery{
			TopologyRecoveryMode: TopologyRecoveryOnlyTransient,
		},
		Locale:     defaultLocale,
		Properties: properties,
	})
	if err != nil {
		t.Fatalf("DialConfig failed: %v", err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		t.Fatalf("Channel creation failed: %v", err)
	}
	defer ch.Close()

	// --- Durable topology (must NOT be recovered by the client) ---
	// The durable queue is bound to a durable exchange so that neither the queue nor
	// the binding qualifies as transient.
	durableExchange := "test_only_transient_durable_ex"
	if err := ch.ExchangeDeclare(durableExchange, "direct", true, false, false, false, nil); err != nil {
		t.Fatalf("durable ExchangeDeclare failed: %v", err)
	}
	defer func() {
		if !conn.IsClosed() {
			_ = ch.ExchangeDelete(durableExchange, false, false)
		}
	}()

	durableQueue := "test_only_transient_durable_q"
	if _, err := ch.QueueDeclare(durableQueue, true, false, false, false, nil); err != nil {
		t.Fatalf("durable QueueDeclare failed: %v", err)
	}
	if err := ch.QueueBind(durableQueue, "durable-key", durableExchange, false, nil); err != nil {
		t.Fatalf("durable QueueBind failed: %v", err)
	}

	// --- Transient topology (must be recovered) ---
	transientExchange := "test_only_transient_ex"
	if err := ch.ExchangeDeclare(transientExchange, "direct", false, true, false, false, nil); err != nil {
		t.Fatalf("transient ExchangeDeclare failed: %v", err)
	}

	transientQueue := "test_only_transient_q"
	if _, err := ch.QueueDeclare(transientQueue, false, false, true, false, nil); err != nil { // exclusive
		t.Fatalf("transient QueueDeclare failed: %v", err)
	}
	transientKey := "transient-key"
	if err := ch.QueueBind(transientQueue, transientKey, transientExchange, false, nil); err != nil {
		t.Fatalf("transient QueueBind failed: %v", err)
	}

	msgs, err := ch.Consume(transientQueue, "only-transient-consumer", true, false, false, false, nil)
	if err != nil {
		t.Fatalf("Consume failed: %v", err)
	}

	// Sanity: routing through the transient topology works pre-recovery.
	if err := ch.PublishWithContext(context.Background(), transientExchange, transientKey, false, false,
		Publishing{ContentType: "text/plain", Body: []byte("pre-recovery")}); err != nil {
		t.Fatalf("pre-recovery publish failed: %v", err)
	}
	select {
	case d, ok := <-msgs:
		if !ok {
			t.Fatalf("Consume channel closed prematurely")
		}
		if string(d.Body) != "pre-recovery" {
			t.Fatalf("Expected 'pre-recovery', got %q", string(d.Body))
		}
		t.Logf("Received message pre-recovery: %s", string(d.Body))
	case <-time.After(5 * time.Second):
		t.Fatalf("Timeout waiting for pre-recovery message")
	}

	// Delete the durable queue out-of-band on a separate non-recovering connection.
	// The test channel still tracks it, so its recovery behavior is observable.
	adminConn, err := DialConfig(amqpURL, Config{Locale: defaultLocale})
	if err != nil {
		t.Fatalf("admin DialConfig failed: %v", err)
	}
	adminCh, err := adminConn.Channel()
	if err != nil {
		t.Fatalf("admin Channel failed: %v", err)
	}
	if _, err := adminCh.QueueDelete(durableQueue, false, false, false); err != nil {
		t.Fatalf("admin QueueDelete failed: %v", err)
	}
	_ = adminCh.Close()
	_ = adminConn.Close()

	// Register state listeners and drop the connection.
	stateChanged := make(chan *StateChanged, 10)
	conn.NotifyStateChange(stateChanged)
	chanStateChanged := make(chan *StateChanged, 10)
	ch.NotifyStateChange(chanStateChanged)

	dropConnection(t, connectionName)

	waitForConnectionOpen(t, stateChanged)
	waitForChannelOpen(t, chanStateChanged)

	// --- Assertion 1: the transient queue, binding and consumer were recovered ---
	if err := ch.PublishWithContext(context.Background(), transientExchange, transientKey, false, false,
		Publishing{ContentType: "text/plain", Body: []byte("post-recovery")}); err != nil {
		t.Fatalf("post-recovery publish failed: %v", err)
	}
	select {
	case d, ok := <-msgs:
		if !ok {
			t.Fatalf("Consume channel closed after recovery")
		}
		if string(d.Body) != "post-recovery" {
			t.Fatalf("Expected 'post-recovery', got %q", string(d.Body))
		}
		t.Logf("Transient queue recovered; received post-recovery message: %s", string(d.Body))
	case <-time.After(10 * time.Second):
		t.Fatalf("Timeout waiting for post-recovery message on recovered transient queue")
	}

	// --- Assertion 2: the durable queue was NOT re-declared during recovery ---
	// A failed passive declare closes the channel. Use a non-recovering connection
	// for this check: running it on the recovering `conn` would trigger the
	// library's own per-channel auto-recovery (Connection.watchChannel ->
	// OnChannelClose -> Channel.Reconnect) for a channel we're intentionally
	// breaking, racing with this function's teardown.
	checkConn, err := DialConfig(amqpURL, Config{Locale: defaultLocale})
	if err != nil {
		t.Fatalf("verification DialConfig failed: %v", err)
	}
	defer checkConn.Close()
	checkCh, err := checkConn.Channel()
	if err != nil {
		t.Fatalf("verification Channel failed: %v", err)
	}
	defer checkCh.Close()
	_, err = checkCh.QueueDeclarePassive(durableQueue, true, false, false, false, nil)
	if err == nil {
		t.Fatalf("Expected durable queue %q to be absent after OnlyTransient recovery, but it exists", durableQueue)
	}
	amqpErr, ok := err.(*Error)
	if !ok {
		t.Fatalf("Expected *Error from passive declare, got %T: %v", err, err)
	}
	if amqpErr.Code != NotFound {
		t.Fatalf("Expected NotFound (404) for skipped durable queue, got code %d", amqpErr.Code)
	}
	t.Logf("Confirmed durable queue %q was not re-declared during OnlyTransient recovery", durableQueue)
}

// TestConnectionRecoveryMultiChannelTopology tests recovery when topology is split across two channels:
// channel 1 declares a transient exchange and server-named exclusive queue, while channel 2
// creates the binding and consumer. After connection recovery both channels and the full
// topology (exchange → binding → queue → consumer) must be functional.
func TestConnectionRecoveryMultiChannelTopology(t *testing.T) {
	connectionName := "test-connection-recovery-multi-channel-topology"

	properties := NewConnectionProperties()
	properties.SetClientConnectionName(connectionName)
	conn, err := DialConfig(amqpURL, Config{
		Recovery:   &Recovery{},
		Locale:     defaultLocale,
		Properties: properties,
	})
	if err != nil {
		t.Fatalf("DialConfig failed: %v", err)
	}
	defer conn.Close()

	// --- Step 1: Channel 1 declares transient exchange and server-named exclusive queue ---
	ch1, err := conn.Channel()
	if err != nil {
		t.Fatalf("Channel 1 creation failed: %v", err)
	}
	defer ch1.Close()

	exchangeName := "test_multi_chan_topology_ex"
	if err := ch1.ExchangeDeclare(
		exchangeName,
		"direct",
		false, // durable
		true,  // auto-delete
		false, // internal
		false, // no-wait
		nil,
	); err != nil {
		t.Fatalf("ExchangeDeclare on ch1 failed: %v", err)
	}
	defer func() {
		_ = ch1.ExchangeDelete(exchangeName, false, false)
	}()

	queue, err := ch1.QueueDeclare(
		"",    // server-generated name
		false, // durable
		false, // auto-delete
		true,  // exclusive
		false, // no-wait
		nil,
	)
	if err != nil {
		t.Fatalf("QueueDeclare on ch1 failed: %v", err)
	}
	preRecoveryQueueName := queue.Name
	t.Logf("Server-generated queue name pre-recovery: %q", preRecoveryQueueName)

	// --- Step 2: Channel 2 declares the binding ---
	ch2, err := conn.Channel()
	if err != nil {
		t.Fatalf("Channel 2 creation failed: %v", err)
	}
	defer ch2.Close()

	routingKey := "multi-chan-key"
	if err := ch2.QueueBind(
		preRecoveryQueueName,
		routingKey,
		exchangeName,
		false,
		nil,
	); err != nil {
		t.Fatalf("QueueBind on ch2 failed: %v", err)
	}

	// --- Step 3: Start consumer on channel 2 ---
	msgs, err := ch2.Consume(
		preRecoveryQueueName,
		"multi-chan-consumer",
		true,  // auto-ack
		false, // exclusive
		false, // no-local
		false, // no-wait
		nil,
	)
	if err != nil {
		t.Fatalf("Consume on ch2 failed: %v", err)
	}

	// --- Step 4: Publish message using channel 1 ---
	if err := ch1.PublishWithContext(
		context.Background(),
		exchangeName,
		routingKey,
		false,
		false,
		Publishing{
			ContentType: "text/plain",
			Body:        []byte("pre-recovery message"),
		},
	); err != nil {
		t.Fatalf("Publish on ch1 pre-recovery failed: %v", err)
	}

	// --- Step 5: Confirm the message is received ---
	select {
	case msg, ok := <-msgs:
		if !ok {
			t.Fatalf("Consumer channel closed prematurely")
		}
		if string(msg.Body) != "pre-recovery message" {
			t.Fatalf("Expected 'pre-recovery message', got %q", string(msg.Body))
		}
		t.Logf("Received pre-recovery message: %s", string(msg.Body))
	case <-time.After(5 * time.Second):
		t.Fatalf("Timeout waiting for pre-recovery message")
	}

	// --- Step 6: Register state change listeners ---
	connStateChanged := make(chan *StateChanged, 10)
	conn.NotifyStateChange(connStateChanged)

	ch1StateChanged := make(chan *StateChanged, 10)
	ch1.NotifyStateChange(ch1StateChanged)

	ch2StateChanged := make(chan *StateChanged, 10)
	ch2.NotifyStateChange(ch2StateChanged)

	// Drop the connection
	dropConnection(t, connectionName)

	// --- Step 7: Wait for connection and both channels to recover ---
	waitForConnectionOpen(t, connStateChanged)
	waitForChannelOpen(t, ch1StateChanged)
	waitForChannelOpen(t, ch2StateChanged)

	// Confirm the server-generated queue name was updated after recovery (it will differ).
	postRecoveryTopology := ch1.TopologyConfiguration(true)
	if len(postRecoveryTopology.Queues) != 1 {
		t.Fatalf("Expected 1 queue in ch2 post-recovery topology, got %d", len(postRecoveryTopology.Queues))
	}
	var postRecoveryQueueName string
	for name := range postRecoveryTopology.Queues {
		postRecoveryQueueName = name
	}
	if postRecoveryQueueName == preRecoveryQueueName {
		t.Logf("Note: server-generated queue name did not change (%q); this can happen when the broker reuses the name", postRecoveryQueueName)
	} else {
		t.Logf("Server-generated queue name changed from %q to %q after recovery", preRecoveryQueueName, postRecoveryQueueName)
	}

	// --- Step 8: Confirm messages continue to be received after recovery ---
	if err := ch1.PublishWithContext(
		context.Background(),
		exchangeName,
		routingKey,
		false,
		false,
		Publishing{
			ContentType: "text/plain",
			Body:        []byte("post-recovery message"),
		},
	); err != nil {
		t.Fatalf("Publish on ch1 post-recovery failed: %v", err)
	}

	select {
	case msg, ok := <-msgs:
		if !ok {
			t.Fatalf("Consumer channel closed after recovery")
		}
		if string(msg.Body) != "post-recovery message" {
			t.Fatalf("Expected 'post-recovery message', got %q", string(msg.Body))
		}
		t.Logf("Received post-recovery message: %s", string(msg.Body))
	case <-time.After(10 * time.Second):
		t.Fatalf("Timeout waiting for post-recovery message")
	}
}

// TestConnectionRecoveryTopologyAllEnabled tests that TopologyRecoveryAllEnabled recovers all
// tracked topology across channels, including durable entities and transient entities.
//
// Topology layout:
//   - ch1 declares a durable non-auto-delete exchange and a durable non-exclusive queue.
//     ch2 creates the binding and consumer for those durable entities.
//   - ch2 declares a transient (auto-delete) exchange and an exclusive queue.
//     ch1 creates the binding and consumer for those transient entities.
//
// After the connection is dropped, the broker deletes the transient entities. AllEnabled
// recovery re-declares all entities and re-subscribes all consumers, so both delivery
// channels continue to work post-recovery.
func TestConnectionRecoveryTopologyAllEnabled(t *testing.T) {
	connectionName := "test-connection-recovery-topology-all-enabled"

	properties := NewConnectionProperties()
	properties.SetClientConnectionName(connectionName)
	conn, err := DialConfig(amqpURL, Config{
		Recovery: &Recovery{
			TopologyRecoveryMode: TopologyRecoveryAllEnabled,
		},
		Locale:     defaultLocale,
		Properties: properties,
	})
	if err != nil {
		t.Fatalf("DialConfig failed: %v", err)
	}
	defer conn.Close()

	ch1, err := conn.Channel()
	if err != nil {
		t.Fatalf("Channel 1 creation failed: %v", err)
	}
	defer ch1.Close()

	ch2, err := conn.Channel()
	if err != nil {
		t.Fatalf("Channel 2 creation failed: %v", err)
	}
	defer ch2.Close()

	// ch1: durable exchange + durable queue (non-auto-delete, non-exclusive)
	durableExchange := "test_all_enabled_durable_ex"
	if err := ch1.ExchangeDeclare(durableExchange, "direct", true, false, false, false, nil); err != nil {
		t.Fatalf("durable ExchangeDeclare on ch1 failed: %v", err)
	}
	defer func() {
		if !conn.IsClosed() {
			_ = ch1.ExchangeDelete(durableExchange, false, false)
		}
	}()

	durableQueue := "test_all_enabled_durable_q"
	if _, err := ch1.QueueDeclare(durableQueue, true, false, false, false, nil); err != nil {
		t.Fatalf("durable QueueDeclare on ch1 failed: %v", err)
	}
	defer func() {
		if !conn.IsClosed() {
			_, _ = ch1.QueueDelete(durableQueue, false, false, false)
		}
	}()

	// ch2 creates binding and consumer for the durable entities
	durableKey := "all-enabled-durable-key"
	if err := ch2.QueueBind(durableQueue, durableKey, durableExchange, false, nil); err != nil {
		t.Fatalf("durable QueueBind on ch2 failed: %v", err)
	}
	msgsFromDurable, err := ch2.Consume(durableQueue, "consumer-all-enabled-durable", true, false, false, false, nil)
	if err != nil {
		t.Fatalf("Consume from durable queue on ch2 failed: %v", err)
	}

	// ch2: transient (auto-delete) exchange + exclusive queue
	transientExchange := "test_all_enabled_transient_ex"
	if err := ch2.ExchangeDeclare(transientExchange, "direct", false, true, false, false, nil); err != nil {
		t.Fatalf("transient ExchangeDeclare on ch2 failed: %v", err)
	}

	transientQueue := "test_all_enabled_transient_q"
	if _, err := ch2.QueueDeclare(transientQueue, false, false, true, false, nil); err != nil {
		t.Fatalf("transient QueueDeclare on ch2 failed: %v", err)
	}

	// ch1 creates binding and consumer for the transient entities
	transientKey := "all-enabled-transient-key"
	if err := ch1.QueueBind(transientQueue, transientKey, transientExchange, false, nil); err != nil {
		t.Fatalf("transient QueueBind on ch1 failed: %v", err)
	}
	msgsFromTransient, err := ch1.Consume(transientQueue, "consumer-all-enabled-transient", true, false, false, false, nil)
	if err != nil {
		t.Fatalf("Consume from transient queue on ch1 failed: %v", err)
	}

	// Pre-recovery: publish to both exchanges and verify delivery
	if err := ch1.PublishWithContext(context.Background(), durableExchange, durableKey, false, false,
		Publishing{ContentType: "text/plain", Body: []byte("pre-recovery-durable")}); err != nil {
		t.Fatalf("pre-recovery publish to durable exchange failed: %v", err)
	}
	if err := ch2.PublishWithContext(context.Background(), transientExchange, transientKey, false, false,
		Publishing{ContentType: "text/plain", Body: []byte("pre-recovery-transient")}); err != nil {
		t.Fatalf("pre-recovery publish to transient exchange failed: %v", err)
	}

	select {
	case msg, ok := <-msgsFromDurable:
		if !ok {
			t.Fatalf("durable consumer channel closed prematurely")
		}
		if string(msg.Body) != "pre-recovery-durable" {
			t.Fatalf("Expected 'pre-recovery-durable', got %q", string(msg.Body))
		}
		t.Logf("Received pre-recovery message from durable queue: %s", string(msg.Body))
	case <-time.After(5 * time.Second):
		t.Fatalf("Timeout waiting for pre-recovery message from durable queue")
	}

	select {
	case msg, ok := <-msgsFromTransient:
		if !ok {
			t.Fatalf("transient consumer channel closed prematurely")
		}
		if string(msg.Body) != "pre-recovery-transient" {
			t.Fatalf("Expected 'pre-recovery-transient', got %q", string(msg.Body))
		}
		t.Logf("Received pre-recovery message from transient queue: %s", string(msg.Body))
	case <-time.After(5 * time.Second):
		t.Fatalf("Timeout waiting for pre-recovery message from transient queue")
	}

	// Register state change listeners
	connStateChanged := make(chan *StateChanged, 10)
	conn.NotifyStateChange(connStateChanged)

	ch1StateChanged := make(chan *StateChanged, 10)
	ch1.NotifyStateChange(ch1StateChanged)

	ch2StateChanged := make(chan *StateChanged, 10)
	ch2.NotifyStateChange(ch2StateChanged)

	dropConnection(t, connectionName)

	waitForConnectionOpen(t, connStateChanged)
	waitForChannelOpen(t, ch1StateChanged)
	waitForChannelOpen(t, ch2StateChanged)

	// Post-recovery: publish and verify both consumers still receive messages.
	// The durable entities survived the broker drop; AllEnabled re-subscribes the consumer.
	// The transient entities were deleted by the broker on drop; AllEnabled re-declares them.
	if err := ch1.PublishWithContext(context.Background(), durableExchange, durableKey, false, false,
		Publishing{ContentType: "text/plain", Body: []byte("post-recovery-durable")}); err != nil {
		t.Fatalf("post-recovery publish to durable exchange failed: %v", err)
	}
	if err := ch2.PublishWithContext(context.Background(), transientExchange, transientKey, false, false,
		Publishing{ContentType: "text/plain", Body: []byte("post-recovery-transient")}); err != nil {
		t.Fatalf("post-recovery publish to transient exchange failed: %v", err)
	}

	select {
	case msg, ok := <-msgsFromDurable:
		if !ok {
			t.Fatalf("durable consumer channel closed after recovery")
		}
		if string(msg.Body) != "post-recovery-durable" {
			t.Fatalf("Expected 'post-recovery-durable', got %q", string(msg.Body))
		}
		t.Logf("Received post-recovery message from durable queue: %s", string(msg.Body))
	case <-time.After(10 * time.Second):
		t.Fatalf("Timeout waiting for post-recovery message from durable queue")
	}

	select {
	case msg, ok := <-msgsFromTransient:
		if !ok {
			t.Fatalf("transient consumer channel closed after recovery")
		}
		if string(msg.Body) != "post-recovery-transient" {
			t.Fatalf("Expected 'post-recovery-transient', got %q", string(msg.Body))
		}
		t.Logf("Received post-recovery message from transient queue: %s", string(msg.Body))
	case <-time.After(10 * time.Second):
		t.Fatalf("Timeout waiting for post-recovery message from transient queue")
	}
}

// TestConnectionRecoveryTopologyDisabled tests that TopologyRecoveryDisabled skips all
// topology and consumer recovery after connection and channel reconnect.
//
// Topology layout:
//   - ch1 declares a durable non-auto-delete exchange and a durable non-exclusive queue.
//     ch2 creates the binding and consumer for those durable entities.
//   - ch2 declares a transient (auto-delete) exchange and an exclusive queue.
//     ch1 creates the binding and consumer for those transient entities.
//
// After the connection is dropped and recovers:
//   - Transient entities are gone (broker deleted them when the connection dropped).
//   - Durable entities are still present (broker retained them).
//   - Neither entity type is re-declared by the client, and consumers are not re-subscribed.
//
// Verification uses a fresh non-recovering connection to confirm the durable exchange
// and queue remain functional after recovery.
func TestConnectionRecoveryTopologyDisabled(t *testing.T) {
	connectionName := "test-connection-recovery-topology-disabled"

	properties := NewConnectionProperties()
	properties.SetClientConnectionName(connectionName)
	conn, err := DialConfig(amqpURL, Config{
		Recovery: &Recovery{
			TopologyRecoveryMode: TopologyRecoveryDisabled,
		},
		Locale:     defaultLocale,
		Properties: properties,
	})
	if err != nil {
		t.Fatalf("DialConfig failed: %v", err)
	}
	defer conn.Close()

	ch1, err := conn.Channel()
	if err != nil {
		t.Fatalf("Channel 1 creation failed: %v", err)
	}
	defer ch1.Close()

	ch2, err := conn.Channel()
	if err != nil {
		t.Fatalf("Channel 2 creation failed: %v", err)
	}
	defer ch2.Close()

	// ch1: durable exchange + durable queue (non-auto-delete, non-exclusive)
	durableExchange := "test_disabled_durable_ex"
	if err := ch1.ExchangeDeclare(durableExchange, "direct", true, false, false, false, nil); err != nil {
		t.Fatalf("durable ExchangeDeclare on ch1 failed: %v", err)
	}
	defer func() {
		if !conn.IsClosed() {
			_ = ch1.ExchangeDelete(durableExchange, false, false)
		}
	}()

	durableQueue := "test_disabled_durable_q"
	if _, err := ch1.QueueDeclare(durableQueue, true, false, false, false, nil); err != nil {
		t.Fatalf("durable QueueDeclare on ch1 failed: %v", err)
	}
	defer func() {
		if !conn.IsClosed() {
			_, _ = ch1.QueueDelete(durableQueue, false, false, false)
		}
	}()

	// ch2 creates binding and consumer for the durable entities
	durableKey := "disabled-durable-key"
	if err := ch2.QueueBind(durableQueue, durableKey, durableExchange, false, nil); err != nil {
		t.Fatalf("durable QueueBind on ch2 failed: %v", err)
	}
	msgsFromDurable, err := ch2.Consume(durableQueue, "consumer-disabled-durable", true, false, false, false, nil)
	if err != nil {
		t.Fatalf("Consume from durable queue on ch2 failed: %v", err)
	}

	// ch2: transient (auto-delete) exchange + exclusive queue
	transientExchange := "test_disabled_transient_ex"
	if err := ch2.ExchangeDeclare(transientExchange, "direct", false, true, false, false, nil); err != nil {
		t.Fatalf("transient ExchangeDeclare on ch2 failed: %v", err)
	}

	transientQueue := "test_disabled_transient_q"
	if _, err := ch2.QueueDeclare(transientQueue, false, false, true, false, nil); err != nil {
		t.Fatalf("transient QueueDeclare on ch2 failed: %v", err)
	}

	// ch1 creates binding and consumer for the transient entities
	transientKey := "disabled-transient-key"
	if err := ch1.QueueBind(transientQueue, transientKey, transientExchange, false, nil); err != nil {
		t.Fatalf("transient QueueBind on ch1 failed: %v", err)
	}
	msgsFromTransient, err := ch1.Consume(transientQueue, "consumer-disabled-transient", true, false, false, false, nil)
	if err != nil {
		t.Fatalf("Consume from transient queue on ch1 failed: %v", err)
	}

	// Pre-recovery: publish to both exchanges and verify delivery
	if err := ch1.PublishWithContext(context.Background(), durableExchange, durableKey, false, false,
		Publishing{ContentType: "text/plain", Body: []byte("pre-recovery-durable")}); err != nil {
		t.Fatalf("pre-recovery publish to durable exchange failed: %v", err)
	}
	if err := ch2.PublishWithContext(context.Background(), transientExchange, transientKey, false, false,
		Publishing{ContentType: "text/plain", Body: []byte("pre-recovery-transient")}); err != nil {
		t.Fatalf("pre-recovery publish to transient exchange failed: %v", err)
	}

	select {
	case msg, ok := <-msgsFromDurable:
		if !ok {
			t.Fatalf("durable consumer channel closed prematurely")
		}
		if string(msg.Body) != "pre-recovery-durable" {
			t.Fatalf("Expected 'pre-recovery-durable', got %q", string(msg.Body))
		}
		t.Logf("Received pre-recovery message from durable queue: %s", string(msg.Body))
	case <-time.After(5 * time.Second):
		t.Fatalf("Timeout waiting for pre-recovery message from durable queue")
	}

	select {
	case msg, ok := <-msgsFromTransient:
		if !ok {
			t.Fatalf("transient consumer channel closed prematurely")
		}
		if string(msg.Body) != "pre-recovery-transient" {
			t.Fatalf("Expected 'pre-recovery-transient', got %q", string(msg.Body))
		}
		t.Logf("Received pre-recovery message from transient queue: %s", string(msg.Body))
	case <-time.After(5 * time.Second):
		t.Fatalf("Timeout waiting for pre-recovery message from transient queue")
	}

	// Register state change listeners
	connStateChanged := make(chan *StateChanged, 10)
	conn.NotifyStateChange(connStateChanged)

	ch1StateChanged := make(chan *StateChanged, 10)
	ch1.NotifyStateChange(ch1StateChanged)

	ch2StateChanged := make(chan *StateChanged, 10)
	ch2.NotifyStateChange(ch2StateChanged)

	dropConnection(t, connectionName)

	// Connection and channels recover (reconnect) even though topology recovery is disabled.
	waitForConnectionOpen(t, connStateChanged)
	waitForChannelOpen(t, ch1StateChanged)
	waitForChannelOpen(t, ch2StateChanged)

	// Verify transient entities are gone (broker deleted them on connection drop).
	// A failed passive declare closes the channel. Use a non-recovering connection
	// for these checks: running them on the recovering `conn` would trigger the
	// library's own per-channel auto-recovery (Connection.watchChannel ->
	// OnChannelClose -> Channel.Reconnect) for a channel we're intentionally
	// breaking, racing with the next check.
	freshConn, err := DialConfig(amqpURL, Config{Locale: defaultLocale})
	if err != nil {
		t.Fatalf("fresh DialConfig failed: %v", err)
	}
	defer freshConn.Close()

	waitForEntityAbsent(t, freshConn, "transient exchange "+transientExchange, func(c *Channel) error {
		return c.ExchangeDeclarePassive(transientExchange, "direct", false, true, false, false, nil)
	})
	waitForEntityAbsent(t, freshConn, "transient queue "+transientQueue, func(c *Channel) error {
		_, err := c.QueueDeclarePassive(transientQueue, false, false, true, false, nil)
		return err
	})

	// Verify durable entities are still present (broker retained them).
	checkDurableCh, err := conn.Channel()
	if err != nil {
		t.Fatalf("verification Channel for durable entities check failed: %v", err)
	}
	defer checkDurableCh.Close()

	err = checkDurableCh.ExchangeDeclarePassive(durableExchange, "direct", true, false, false, false, nil)
	if err != nil {
		t.Fatalf("Expected durable exchange %q to be present after TopologyRecoveryDisabled, but got: %v", durableExchange, err)
	}
	t.Logf("Confirmed durable exchange %q is still present after TopologyRecoveryDisabled", durableExchange)

	_, err = checkDurableCh.QueueDeclarePassive(durableQueue, true, false, false, false, nil)
	if err != nil {
		t.Fatalf("Expected durable queue %q to be present after TopologyRecoveryDisabled, but got: %v", durableQueue, err)
	}
	t.Logf("Confirmed durable queue %q is still present after TopologyRecoveryDisabled", durableQueue)

	// Verify durable topology is functional, reusing the non-recovering connection above.
	freshCh, err := freshConn.Channel()
	if err != nil {
		t.Fatalf("fresh Channel failed: %v", err)
	}
	defer freshCh.Close()

	freshMsgs, err := freshCh.Consume(durableQueue, "consumer-disabled-fresh", true, false, false, false, nil)
	if err != nil {
		t.Fatalf("fresh Consume on durable queue failed: %v", err)
	}

	if err := freshCh.PublishWithContext(context.Background(), durableExchange, durableKey, false, false,
		Publishing{ContentType: "text/plain", Body: []byte("post-recovery-durable")}); err != nil {
		t.Fatalf("fresh publish to durable exchange failed: %v", err)
	}

	select {
	case msg, ok := <-freshMsgs:
		if !ok {
			t.Fatalf("fresh consumer channel closed prematurely")
		}
		if string(msg.Body) != "post-recovery-durable" {
			t.Fatalf("Expected 'post-recovery-durable', got %q", string(msg.Body))
		}
		t.Logf("Received post-recovery message from durable queue via fresh connection: %s", string(msg.Body))
	case <-time.After(10 * time.Second):
		t.Fatalf("Timeout waiting for post-recovery message via fresh connection")
	}
}

func TestChannelRecoveryRestoresQosInEveryTopologyRecoveryMode(t *testing.T) {
	modes := []struct {
		name string
		mode TopologyRecoveryMode
	}{
		{"AllEnabled", TopologyRecoveryAllEnabled},
		{"OnlyTransient", TopologyRecoveryOnlyTransient},
		{"Disabled", TopologyRecoveryDisabled},
	}
	triggers := []string{"ConnectionDrop", "ChannelError"}
	for _, m := range modes {
		for _, trigger := range triggers {
			t.Run(m.name+"/"+trigger, func(t *testing.T) {
				const messages = 5
				queue := "test-qos-recovery-" + m.name + "-" + trigger
				connectionName := queue + "-conn"

				admin := integrationConnection(t, "qos recovery admin")
				defer admin.Close()
				adminCh, err := admin.Channel()
				if err != nil {
					t.Fatalf("admin Channel failed: %v", err)
				}
				if _, err := adminCh.QueueDeclare(queue, true, false, false, false, nil); err != nil {
					t.Fatalf("QueueDeclare failed: %v", err)
				}
				defer func() { _, _ = adminCh.QueueDelete(queue, false, false, false) }()

				properties := NewConnectionProperties()
				properties.SetClientConnectionName(connectionName)
				conn, err := DialConfig(amqpURL, Config{
					Recovery: &Recovery{
						TopologyRecoveryMode: m.mode,
						ReconnectionConfig:   &ReconnectionConfig{MaxRetryCount: 5, RetryInterval: time.Second},
					},
					Locale:     defaultLocale,
					Properties: properties,
				})
				if err != nil {
					t.Fatalf("DialConfig failed: %v", err)
				}
				defer conn.Close()

				ch, err := conn.Channel()
				if err != nil {
					t.Fatalf("Channel failed: %v", err)
				}
				if err := ch.Qos(1, 0, false); err != nil {
					t.Fatalf("Qos failed: %v", err)
				}

				// A per-consumer prefetch only applies to consumers created after basic.qos,
				// so a consumer re-subscribed by topology recovery checks the replay order.
				recoversConsumers := m.mode != TopologyRecoveryDisabled
				var deliveries <-chan Delivery
				if recoversConsumers {
					if deliveries, err = ch.Consume(queue, "", false, false, false, false, nil); err != nil {
						t.Fatalf("Consume failed: %v", err)
					}
				}

				chanStateChanged := make(chan *StateChanged, 10)
				ch.NotifyStateChange(chanStateChanged)

				if trigger == "ConnectionDrop" {
					connStateChanged := make(chan *StateChanged, 10)
					conn.NotifyStateChange(connStateChanged)
					dropConnection(t, connectionName)
					waitForConnectionOpen(t, connStateChanged)
				} else if _, err := ch.QueueDeclarePassive(queue+"-missing", true, false, false, false, nil); err == nil {
					t.Fatalf("QueueDeclarePassive of a missing queue should error")
				}
				waitForChannelOpen(t, chanStateChanged)

				for i := 0; i < messages; i++ {
					if err := adminCh.PublishWithContext(context.Background(), "", queue, false, false, Publishing{Body: []byte("m")}); err != nil {
						t.Fatalf("Publish failed: %v", err)
					}
				}

				if !recoversConsumers {
					if deliveries, err = ch.Consume(queue, "", false, false, false, false, nil); err != nil {
						t.Fatalf("Consume failed: %v", err)
					}
				}

				select {
				case _, ok := <-deliveries:
					if !ok {
						t.Fatalf("Deliveries channel closed before the first delivery")
					}
				case <-time.After(5 * time.Second):
					t.Fatalf("Timeout waiting for the first delivery")
				}
				select {
				case _, ok := <-deliveries:
					if !ok {
						t.Fatalf("Deliveries channel closed while waiting for the prefetch limit")
					}
					t.Fatalf("Received a second unacked delivery; QoS prefetch of 1 was not restored")
				case <-time.After(time.Second):
				}
			})
		}
	}
}

// TestConnectionRecoveryExhaustionDoesNotPanic verifies that when topology
// recovery fails on every retry and recovery is ultimately exhausted, the final
// cleanup() does not double-close the NotifyClose/NotifyBlocked listener channels.
//
// The failure path is: a recoverable drop starts recovery; a queue that can no
// longer be redeclared (its definition was changed out-of-band) makes
// RecoverTopology fail (OnTopologyEntityError returns false to abort, not skip);
// Reconnect() calls Close() on the transport, whose reader raises a
// non-recoverable shutdown that closes the listeners; after retries are exhausted
// OnConnectionClose calls cleanup(), which closed the same listeners a second time
// and panicked with "close of closed channel". A registered NotifyClose listener
// is required to surface the panic.
func TestConnectionRecoveryExhaustionDoesNotPanic(t *testing.T) {
	connectionName := "test-connection-recovery-exhaustion-no-panic"
	properties := NewConnectionProperties()
	properties.SetClientConnectionName(connectionName)

	conn, err := DialConfig(amqpURL, Config{
		Recovery: &Recovery{
			ReconnectionConfig: &ReconnectionConfig{
				MaxRetryCount: 2,
				RetryInterval: 1 * time.Second,
			},
			TopologyRecoveryMode: TopologyRecoveryAllEnabled,
			// Return false to abort topology recovery on any entity error.
			// Without this, the default behavior skips the failed entity and
			// recovery succeeds — the connection never reaches StateClosed.
			OnTopologyEntityError: func(_ *Connection, _ TopologyRecoveryEntity) bool {
				return false
			},
		},
		Locale:     defaultLocale,
		Properties: properties,
	})
	if err != nil {
		t.Fatalf("DialConfig failed: %v", err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		t.Fatalf("Channel creation failed: %v", err)
	}

	// A durable queue tracked for recovery. We will change its definition
	// out-of-band so the recovery-time redeclare fails with precondition_failed.
	queueName := "test_recovery_exhaustion_q"
	if _, err := ch.QueueDeclare(queueName, true, false, false, false, Table{"x-max-length": int32(10)}); err != nil {
		t.Fatalf("QueueDeclare failed: %v", err)
	}
	defer func() {
		// Clean up via a fresh connection; the recovering one is expected to die.
		cleanupConn, derr := DialConfig(amqpURL, Config{Locale: defaultLocale})
		if derr != nil {
			return
		}
		defer cleanupConn.Close()
		if cleanupCh, cerr := cleanupConn.Channel(); cerr == nil {
			_, _ = cleanupCh.QueueDelete(queueName, false, false, false)
		}
	}()

	// Register a NotifyClose listener: this is the channel that cleanup()
	// double-closed. Drain it concurrently (the realistic usage) so the listener
	// never blocks shutdown's send; a blocked send would exercise an unrelated,
	// pre-existing send/close race in shutdown() rather than the double-close this
	// test targets. The drain goroutine exits when the channel is finally closed.
	closeCh := conn.NotifyClose(make(chan *Error, 1))
	closeDrained := make(chan struct{})
	go func() {
		defer close(closeDrained)
		for range closeCh {
		}
	}()

	// Out-of-band: delete and redeclare the queue with a conflicting definition so
	// the client's recovery redeclare fails.
	adminConn, err := DialConfig(amqpURL, Config{Locale: defaultLocale})
	if err != nil {
		t.Fatalf("admin DialConfig failed: %v", err)
	}
	adminCh, err := adminConn.Channel()
	if err != nil {
		t.Fatalf("admin Channel failed: %v", err)
	}
	if _, err := adminCh.QueueDelete(queueName, false, false, false); err != nil {
		t.Fatalf("admin QueueDelete failed: %v", err)
	}
	if _, err := adminCh.QueueDeclare(queueName, true, false, false, false, Table{"x-max-length": int32(99)}); err != nil {
		t.Fatalf("admin QueueDeclare failed: %v", err)
	}
	_ = adminConn.Close()

	stateChanged := make(chan *StateChanged, 20)
	conn.NotifyStateChange(stateChanged)

	// Drop the client connection to trigger recovery, which will fail to recover
	// the now-conflicting queue and eventually exhaust retries.
	dropConnection(t, connectionName)

	// Wait for the connection to reach its terminal Closed state. If cleanup()
	// double-closes the listeners it panics and crashes the test binary, so simply
	// reaching this state without a panic is the assertion.
	timeout := time.After(30 * time.Second)
	for {
		select {
		case sc := <-stateChanged:
			t.Logf("Connection state changed: %s", sc)
			if sc.To == StateClosed {
				goto closed
			}
		case <-timeout:
			t.Fatalf("Timeout waiting for connection to reach StateClosed after recovery exhaustion")
		}
	}

closed:
	// The NotifyClose listener must be closed (not double-closed -> panic) exactly
	// once. The drain goroutine returns only when the channel is closed.
	select {
	case <-closeDrained:
		// Listener was finalized and closed cleanly.
	case <-time.After(5 * time.Second):
		t.Fatalf("NotifyClose listener was not closed after recovery exhaustion")
	}

	if !conn.IsClosed() {
		t.Fatalf("expected connection to be closed after recovery exhaustion")
	}
	t.Log("Recovery exhaustion completed without panicking on listener cleanup")
}

// TestConnectionRecoveryAutoDeleteTopologyForgotten verifies "forget on auto-delete" behaviour:
//
//  1. An auto-delete queue is forgotten from tracking only when its LAST consumer
//     is cancelled.  Cancelling the first of two consumers must keep the queue tracked.
//
//  2. An auto-delete exchange is forgotten from tracking when its last queue-binding
//     is removed via QueueUnbind.
//
//  3. After connection recovery, neither the forgotten queue nor the forgotten exchange
//     are re-declared on the broker — a passive declare returns NotFound.
func TestConnectionRecoveryAutoDeleteTopologyForgotten(t *testing.T) {
	connectionName := "test-connection-recovery-auto-delete-forgotten"

	properties := NewConnectionProperties()
	properties.SetClientConnectionName(connectionName)
	conn, err := DialConfig(amqpURL, Config{
		Recovery:   &Recovery{},
		Locale:     defaultLocale,
		Properties: properties,
	})
	if err != nil {
		t.Fatalf("DialConfig failed: %v", err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		t.Fatalf("Channel creation failed: %v", err)
	}
	defer ch.Close()

	// -----------------------------------------------------------------------
	// Part 1 — auto-delete queue: forgotten only after the LAST consumer cancel
	// -----------------------------------------------------------------------

	adQueueExchange := "test_auto_delete_queue_exchange"
	err = ch.ExchangeDeclare(adQueueExchange, "direct", false, true, false, false, nil)
	if err != nil {
		t.Fatalf("ExchangeDeclare failed: %v", err)
	}
	defer func() { _ = ch.ExchangeDelete(adQueueExchange, false, false) }()

	adQueue := "test_auto_delete_queue"
	_, err = ch.QueueDeclare(adQueue, false, true, true, false, nil)
	if err != nil {
		t.Fatalf("QueueDeclare failed: %v", err)
	}

	err = ch.QueueBind(adQueue, "ad-key", adQueueExchange, false, nil)
	if err != nil {
		t.Fatalf("QueueBind failed: %v", err)
	}

	// Register two consumers.
	_, err = ch.Consume(adQueue, "consumer-ad-1", true, false, false, false, nil)
	if err != nil {
		t.Fatalf("Consume (consumer 1) failed: %v", err)
	}
	_, err = ch.Consume(adQueue, "consumer-ad-2", true, false, false, false, nil)
	if err != nil {
		t.Fatalf("Consume (consumer 2) failed: %v", err)
	}

	// Cancel the first consumer — queue must still be tracked.
	if err := ch.Cancel("consumer-ad-1", false); err != nil {
		t.Fatalf("Cancel consumer-ad-1 failed: %v", err)
	}
	topology := ch.TopologyConfiguration(true)
	if _, found := topology.Queues[adQueue]; !found {
		t.Fatalf("Expected auto-delete queue %q to remain tracked after first consumer cancel (second still active)", adQueue)
	}
	t.Logf("After first cancel: queue %q is correctly still tracked", adQueue)

	// Cancel the second (last) consumer — queue AND its binding must be forgotten.
	if err := ch.Cancel("consumer-ad-2", false); err != nil {
		t.Fatalf("Cancel consumer-ad-2 failed: %v", err)
	}
	topology = ch.TopologyConfiguration(true)
	if _, found := topology.Queues[adQueue]; found {
		t.Fatalf("Expected auto-delete queue %q to be forgotten after last consumer cancel, but it is still tracked", adQueue)
	}
	t.Logf("After last cancel: queue %q is correctly forgotten", adQueue)

	// The exchange sourced a binding to the (now-gone) queue; it must also be forgotten.
	if _, found := topology.Exchanges[adQueueExchange]; found {
		t.Fatalf("Expected auto-delete exchange %q to be forgotten after its last binding was removed, but it is still tracked", adQueueExchange)
	}
	t.Logf("Auto-delete exchange %q was correctly cascade-forgotten", adQueueExchange)

	// -----------------------------------------------------------------------
	// Part 2 — auto-delete exchange: forgotten via QueueUnbind
	// -----------------------------------------------------------------------

	adExchange := "test_auto_delete_exchange_unbind"
	err = ch.ExchangeDeclare(adExchange, "direct", false, true, false, false, nil)
	if err != nil {
		t.Fatalf("ExchangeDeclare (ad exchange) failed: %v", err)
	}
	defer func() { _ = ch.ExchangeDelete(adExchange, false, false) }()

	// Use a durable, non-auto-delete queue so only the exchange is the auto-delete entity.
	durableQueue := "test_auto_delete_exchange_durable_q"
	_, err = ch.QueueDeclare(durableQueue, true, false, false, false, nil)
	if err != nil {
		t.Fatalf("QueueDeclare (durable) failed: %v", err)
	}
	defer func() { _, _ = ch.QueueDelete(durableQueue, false, false, false) }()

	err = ch.QueueBind(durableQueue, "unbind-key", adExchange, false, nil)
	if err != nil {
		t.Fatalf("QueueBind failed: %v", err)
	}

	// Confirm the exchange is tracked pre-unbind.
	topology = ch.TopologyConfiguration(true)
	if _, found := topology.Exchanges[adExchange]; !found {
		t.Fatalf("Expected auto-delete exchange %q to be tracked before unbind", adExchange)
	}

	// Remove the binding — exchange should be forgotten immediately.
	err = ch.QueueUnbind(durableQueue, "unbind-key", adExchange, nil)
	if err != nil {
		t.Fatalf("QueueUnbind failed: %v", err)
	}
	topology = ch.TopologyConfiguration(true)
	if _, found := topology.Exchanges[adExchange]; found {
		t.Fatalf("Expected auto-delete exchange %q to be forgotten after last QueueUnbind, but it is still tracked", adExchange)
	}
	t.Logf("Auto-delete exchange %q correctly forgotten after QueueUnbind", adExchange)

	// -----------------------------------------------------------------------
	// Part 3 — recovery must NOT re-declare forgotten entities on the broker
	// -----------------------------------------------------------------------

	// Declare a surviving entity so we have something to confirm recovery ran.
	survivorQueue := "test_auto_delete_forgotten_survivor"
	_, err = ch.QueueDeclare(survivorQueue, false, false, true, false, nil)
	if err != nil {
		t.Fatalf("QueueDeclare (survivor) failed: %v", err)
	}
	survivorMsgs, err := ch.Consume(survivorQueue, "consumer-survivor", true, false, false, false, nil)
	if err != nil {
		t.Fatalf("Consume (survivor) failed: %v", err)
	}

	stateChanged := make(chan *StateChanged, 10)
	conn.NotifyStateChange(stateChanged)
	chanStateChanged := make(chan *StateChanged, 10)
	ch.NotifyStateChange(chanStateChanged)

	dropConnection(t, connectionName)

	waitForConnectionOpen(t, stateChanged)
	waitForChannelOpen(t, chanStateChanged)

	// Confirm recovery ran: publish to the survivor queue and wait for delivery.
	if err := ch.PublishWithContext(
		context.Background(),
		"", survivorQueue, false, false,
		Publishing{ContentType: "text/plain", Body: []byte("recovery-probe")},
	); err != nil {
		t.Fatalf("publish to survivor queue post-recovery failed: %v", err)
	}
	select {
	case msg, ok := <-survivorMsgs:
		if !ok {
			t.Fatalf("survivor consumer channel closed after recovery")
		}
		if string(msg.Body) != "recovery-probe" {
			t.Fatalf("Expected 'recovery-probe', got %q", string(msg.Body))
		}
		t.Logf("Survivor consumer received post-recovery message: %s", string(msg.Body))
	case <-time.After(10 * time.Second):
		t.Fatalf("Timeout waiting for post-recovery message on survivor queue")
	}

	// The auto-delete queue and exchange were forgotten before the drop, so recovery
	// must not re-declare them.  Use fresh throwaway channels on a non-recovering
	// connection for passive declares: a failed passive declare closes its channel,
	// and running the check on the recovering `conn` would trigger the library's own
	// per-channel auto-recovery (Connection.watchChannel -> OnChannelClose ->
	// Channel.Reconnect) for a channel we're intentionally breaking, racing with the
	// next check.
	checkConn, err := DialConfig(amqpURL, Config{Locale: defaultLocale})
	if err != nil {
		t.Fatalf("verification DialConfig failed: %v", err)
	}
	defer checkConn.Close()

	waitForEntityAbsent(t, checkConn, "auto-delete queue "+adQueue, func(c *Channel) error {
		_, err := c.QueueDeclarePassive(adQueue, false, true, true, false, nil)
		return err
	})
	waitForEntityAbsent(t, checkConn, "auto-delete exchange "+adQueueExchange, func(c *Channel) error {
		return c.ExchangeDeclarePassive(adQueueExchange, "direct", false, true, false, false, nil)
	})
}

// TestConnectionRecoveryAutoDeleteExchangeCascade verifies four cascade scenarios
// for auto-delete exchange forgetting that go beyond a simple QueueUnbind:
//
//  1. Explicit QueueDelete removes the queue's bindings; the source auto-delete
//     exchange is cascade-forgotten because it now has no bindings.
//
//  2. ExchangeUnbind on an exchange-to-exchange binding cascade-forgets the source
//     auto-delete exchange when no bindings remain sourced from it.
//
//  3. Full chain outerExchange→innerExchange→queue with one consumer: cancelling
//     the last consumer cascade-forgets the queue, then innerExchange, then
//     outerExchange, verified both in the topology store and on the broker after
//     connection recovery.
//
//  4. ExchangeDelete of the destination exchange in an exchange-to-exchange binding
//     cascade-forgets the auto-delete source exchange when no other bindings remain
//     sourced from it.
func TestConnectionRecoveryAutoDeleteExchangeCascade(t *testing.T) {
	connectionName := "test-connection-recovery-auto-delete-exchange-cascade"

	properties := NewConnectionProperties()
	properties.SetClientConnectionName(connectionName)
	conn, err := DialConfig(amqpURL, Config{
		Recovery:   &Recovery{},
		Locale:     defaultLocale,
		Properties: properties,
	})
	if err != nil {
		t.Fatalf("DialConfig failed: %v", err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		t.Fatalf("Channel creation failed: %v", err)
	}
	defer ch.Close()

	// -----------------------------------------------------------------------
	// Scenario 1 — QueueDelete cascades to auto-delete source exchange
	// -----------------------------------------------------------------------

	s1Exchange := "test_cascade_s1_exchange"
	if err := ch.ExchangeDeclare(s1Exchange, "direct", false, true, false, false, nil); err != nil {
		t.Fatalf("s1 ExchangeDeclare failed: %v", err)
	}
	defer func() { _ = ch.ExchangeDelete(s1Exchange, false, false) }()

	// Durable queue so that QueueDelete is an explicit action (not auto-delete lifecycle).
	s1Queue := "test_cascade_s1_queue"
	if _, err := ch.QueueDeclare(s1Queue, true, false, false, false, nil); err != nil {
		t.Fatalf("s1 QueueDeclare failed: %v", err)
	}
	if err := ch.QueueBind(s1Queue, "s1-key", s1Exchange, false, nil); err != nil {
		t.Fatalf("s1 QueueBind failed: %v", err)
	}

	// Verify exchange is tracked before the delete.
	if _, found := ch.TopologyConfiguration(true).Exchanges[s1Exchange]; !found {
		t.Fatalf("s1: expected exchange %q to be tracked before QueueDelete", s1Exchange)
	}

	// Explicitly delete the queue — this removes its binding and must cascade-forget
	// the now-binding-free auto-delete exchange.
	if _, err := ch.QueueDelete(s1Queue, false, false, false); err != nil {
		t.Fatalf("s1 QueueDelete failed: %v", err)
	}
	if _, found := ch.TopologyConfiguration(true).Exchanges[s1Exchange]; found {
		t.Fatalf("s1: auto-delete exchange %q must be forgotten after QueueDelete removed its last binding, but it is still tracked", s1Exchange)
	}
	t.Logf("Scenario 1 OK: exchange %q cascade-forgotten after QueueDelete", s1Exchange)

	// -----------------------------------------------------------------------
	// Scenario 2 — ExchangeUnbind (exchange-to-exchange) cascades to source
	// -----------------------------------------------------------------------

	s2Source := "test_cascade_s2_source_exchange"
	s2Dest := "test_cascade_s2_dest_exchange"
	if err := ch.ExchangeDeclare(s2Source, "fanout", false, true, false, false, nil); err != nil {
		t.Fatalf("s2 source ExchangeDeclare failed: %v", err)
	}
	defer func() { _ = ch.ExchangeDelete(s2Source, false, false) }()
	// Destination does not have to be auto-delete; only the source is checked.
	if err := ch.ExchangeDeclare(s2Dest, "direct", true, false, false, false, nil); err != nil {
		t.Fatalf("s2 dest ExchangeDeclare failed: %v", err)
	}
	defer func() { _ = ch.ExchangeDelete(s2Dest, false, false) }()

	if err := ch.ExchangeBind(s2Dest, "", s2Source, false, nil); err != nil {
		t.Fatalf("s2 ExchangeBind failed: %v", err)
	}

	// Verify source exchange is tracked before the unbind.
	if _, found := ch.TopologyConfiguration(true).Exchanges[s2Source]; !found {
		t.Fatalf("s2: expected source exchange %q to be tracked before ExchangeUnbind", s2Source)
	}

	if err := ch.ExchangeUnbind(s2Dest, "", s2Source, false, nil); err != nil {
		t.Fatalf("s2 ExchangeUnbind failed: %v", err)
	}
	if _, found := ch.TopologyConfiguration(true).Exchanges[s2Source]; found {
		t.Fatalf("s2: auto-delete source exchange %q must be forgotten after ExchangeUnbind removed its last binding, but it is still tracked", s2Source)
	}
	t.Logf("Scenario 2 OK: source exchange %q cascade-forgotten after ExchangeUnbind", s2Source)

	// -----------------------------------------------------------------------
	// Scenario 3 — full chain: outerExchange → innerExchange → queue → consumer
	//
	// Cancelling the last consumer must cascade-forget: queue → innerExchange →
	// outerExchange, and recovery must not re-declare any of them.
	// -----------------------------------------------------------------------

	outerExchange := "test_cascade_s3_outer_exchange"
	innerExchange := "test_cascade_s3_inner_exchange"
	s3Queue := "test_cascade_s3_queue"

	if err := ch.ExchangeDeclare(outerExchange, "fanout", false, true, false, false, nil); err != nil {
		t.Fatalf("s3 outerExchange ExchangeDeclare failed: %v", err)
	}
	defer func() { _ = ch.ExchangeDelete(outerExchange, false, false) }()

	if err := ch.ExchangeDeclare(innerExchange, "direct", false, true, false, false, nil); err != nil {
		t.Fatalf("s3 innerExchange ExchangeDeclare failed: %v", err)
	}
	defer func() { _ = ch.ExchangeDelete(innerExchange, false, false) }()

	// outerExchange → innerExchange
	if err := ch.ExchangeBind(innerExchange, "", outerExchange, false, nil); err != nil {
		t.Fatalf("s3 ExchangeBind (outer→inner) failed: %v", err)
	}

	// innerExchange → queue; exclusive+auto-delete satisfies RabbitMQ 3.12+.
	if _, err := ch.QueueDeclare(s3Queue, false, true, true, false, nil); err != nil {
		t.Fatalf("s3 QueueDeclare failed: %v", err)
	}
	if err := ch.QueueBind(s3Queue, "s3-key", innerExchange, false, nil); err != nil {
		t.Fatalf("s3 QueueBind (inner→queue) failed: %v", err)
	}

	if _, err := ch.Consume(s3Queue, "consumer-s3", true, false, false, false, nil); err != nil {
		t.Fatalf("s3 Consume failed: %v", err)
	}

	// Verify full chain is tracked before the cancel.
	topo := ch.TopologyConfiguration(true)
	for _, name := range []string{outerExchange, innerExchange} {
		if _, found := topo.Exchanges[name]; !found {
			t.Fatalf("s3: expected exchange %q to be tracked before consumer cancel", name)
		}
	}
	if _, found := topo.Queues[s3Queue]; !found {
		t.Fatalf("s3: expected queue %q to be tracked before consumer cancel", s3Queue)
	}

	// Cancel the only consumer — this must cascade-forget the queue, then
	// innerExchange (its only binding is gone), then outerExchange (its only
	// exchange-to-exchange binding is gone).
	if err := ch.Cancel("consumer-s3", false); err != nil {
		t.Fatalf("s3 Cancel failed: %v", err)
	}

	topo = ch.TopologyConfiguration(true)
	if _, found := topo.Queues[s3Queue]; found {
		t.Fatalf("s3: queue %q must be forgotten after last consumer cancel, but still tracked", s3Queue)
	}
	if _, found := topo.Exchanges[innerExchange]; found {
		t.Fatalf("s3: innerExchange %q must be cascade-forgotten after queue was forgotten, but still tracked", innerExchange)
	}
	if _, found := topo.Exchanges[outerExchange]; found {
		t.Fatalf("s3: outerExchange %q must be cascade-forgotten after innerExchange was forgotten, but still tracked", outerExchange)
	}
	t.Logf("Scenario 3 OK: full chain cascade-forgotten on last consumer cancel")

	// Verify on the broker after connection recovery: none of the chain entities
	// must be re-declared.  Use a surviving exclusive queue so we can confirm that
	// recovery actually ran before checking the absent entities.
	survivorQueue := "test_cascade_s3_survivor"
	if _, err := ch.QueueDeclare(survivorQueue, false, false, true, false, nil); err != nil {
		t.Fatalf("s3 survivor QueueDeclare failed: %v", err)
	}
	survivorMsgs, err := ch.Consume(survivorQueue, "consumer-s3-survivor", true, false, false, false, nil)
	if err != nil {
		t.Fatalf("s3 survivor Consume failed: %v", err)
	}

	stateChanged := make(chan *StateChanged, 10)
	conn.NotifyStateChange(stateChanged)
	chanStateChanged := make(chan *StateChanged, 10)
	ch.NotifyStateChange(chanStateChanged)

	dropConnection(t, connectionName)
	waitForConnectionOpen(t, stateChanged)
	waitForChannelOpen(t, chanStateChanged)

	// Confirm recovery ran via the survivor queue.
	if err := ch.PublishWithContext(context.Background(), "", survivorQueue, false, false,
		Publishing{ContentType: "text/plain", Body: []byte("s3-probe")}); err != nil {
		t.Fatalf("s3 publish to survivor queue failed: %v", err)
	}
	select {
	case msg, ok := <-survivorMsgs:
		if !ok {
			t.Fatalf("s3 survivor consumer channel closed after recovery")
		}
		if string(msg.Body) != "s3-probe" {
			t.Fatalf("s3 survivor: expected 's3-probe', got %q", string(msg.Body))
		}
		t.Logf("s3 survivor received post-recovery message: %s", string(msg.Body))
	case <-time.After(10 * time.Second):
		t.Fatalf("s3: timeout waiting for post-recovery message on survivor queue")
	}

	// Each of the three cascade-forgotten entities must be absent on the broker.
	type passiveCheck struct {
		name string
		fn   func(*Channel) error
	}
	checks := []passiveCheck{
		{
			name: "queue " + s3Queue,
			fn: func(c *Channel) error {
				_, err := c.QueueDeclarePassive(s3Queue, false, true, true, false, nil)
				return err
			},
		},
		{
			name: "innerExchange " + innerExchange,
			fn: func(c *Channel) error {
				return c.ExchangeDeclarePassive(innerExchange, "direct", false, true, false, false, nil)
			},
		},
		{
			name: "outerExchange " + outerExchange,
			fn: func(c *Channel) error {
				return c.ExchangeDeclarePassive(outerExchange, "fanout", false, true, false, false, nil)
			},
		},
	}
	// Use a plain, non-recovering connection for these checks: each is expected
	// to close its channel with a 404, and running them on the recovering
	// `conn` would trigger the library's own per-channel auto-recovery
	// (Connection.watchChannel -> OnChannelClose -> Channel.Reconnect) for a
	// channel we're intentionally breaking, racing with the next check.
	verifyConn, err := DialConfig(amqpURL, Config{Locale: defaultLocale})
	if err != nil {
		t.Fatalf("s3 verification connection failed: %v", err)
	}
	defer verifyConn.Close()

	for _, ck := range checks {
		waitForEntityAbsent(t, verifyConn, "s3 "+ck.name, ck.fn)
	}

	// -----------------------------------------------------------------------
	// Scenario 4 — ExchangeDelete of destination cascades to auto-delete source
	//
	// Explicitly deleting the destination exchange of an exchange-to-exchange
	// binding must cascade-forget the auto-delete source exchange from the
	// topology store when no other bindings remain sourced from it.
	// -----------------------------------------------------------------------

	s4Source := "test_cascade_s4_source_exchange"
	s4Dest := "test_cascade_s4_dest_exchange"

	if err := ch.ExchangeDeclare(s4Source, "fanout", false, true, false, false, nil); err != nil {
		t.Fatalf("s4 source ExchangeDeclare failed: %v", err)
	}
	// s4Source is auto-delete: the broker removes it when its last binding is gone,
	// so no explicit cleanup defer is needed.
	if err := ch.ExchangeDeclare(s4Dest, "direct", false, false, false, false, nil); err != nil {
		t.Fatalf("s4 dest ExchangeDeclare failed: %v", err)
	}
	// s4Dest is deleted in the test body below; no defer needed.

	if err := ch.ExchangeBind(s4Dest, "", s4Source, false, nil); err != nil {
		t.Fatalf("s4 ExchangeBind (source→dest) failed: %v", err)
	}

	// Verify source exchange is tracked before the delete.
	if _, found := ch.TopologyConfiguration(true).Exchanges[s4Source]; !found {
		t.Fatalf("s4: expected source exchange %q to be tracked before ExchangeDelete of destination", s4Source)
	}

	// Explicitly delete the destination exchange. removeExchangeLocked collects
	// s4Source as a cascade candidate (it sourced a binding pointing to the deleted
	// exchange), and maybeDeleteRecordedAutoDeleteExchange must then forget it
	// because no bindings remain sourced from it.
	if err := ch.ExchangeDelete(s4Dest, false, false); err != nil {
		t.Fatalf("s4 ExchangeDelete dest failed: %v", err)
	}
	if _, found := ch.TopologyConfiguration(true).Exchanges[s4Source]; found {
		t.Fatalf("s4: auto-delete source exchange %q must be forgotten after ExchangeDelete removed its only e2e binding, but it is still tracked", s4Source)
	}
	t.Logf("Scenario 4 OK: source exchange %q cascade-forgotten after ExchangeDelete of destination %q", s4Source, s4Dest)
}

// TestConnectionRecoverySkipAndContinue tests that when a topology entity fails to
// recover, OnTopologyEntityError can skip it and recovery still completes successfully.
// The StateReconnecting→StateOpen transition must carry the skipped entities in
// SkippedTopologyEntities so the caller can observe what was not restored.
func TestConnectionRecoverySkipAndContinue(t *testing.T) {
	connectionName := "test-connection-recovery-skip-and-continue"
	properties := NewConnectionProperties()
	properties.SetClientConnectionName(connectionName)

	// 1. Declare topology: auto-delete exchange, durable queue (with x-max-length),
	//    a binding, and a consumer.
	conn, err := DialConfig(amqpURL, Config{
		Recovery: &Recovery{
			// Explicitly return true to skip the failed entity and continue recovery.
			OnTopologyEntityError: func(_ *Connection, e TopologyRecoveryEntity) bool {
				return true
			},
		},
		Locale:     defaultLocale,
		Properties: properties,
	})
	if err != nil {
		t.Fatalf("DialConfig failed: %v", err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		t.Fatalf("Channel creation failed: %v", err)
	}
	defer ch.Close()

	exchangeName := "test_skip_continue_ex"
	if err := ch.ExchangeDeclare(exchangeName, "direct", false, true, false, false, nil); err != nil {
		t.Fatalf("ExchangeDeclare failed: %v", err)
	}
	defer func() {
		if !conn.IsClosed() {
			_ = ch.ExchangeDelete(exchangeName, false, false)
		}
	}()

	queueName := "test_skip_continue_q"
	if _, err := ch.QueueDeclare(queueName, true, false, false, false, Table{"x-max-length": int32(10)}); err != nil {
		t.Fatalf("QueueDeclare failed: %v", err)
	}
	defer func() {
		// ch may be closed after the conflicting-queue error during recovery; use a
		// fresh channel for cleanup so the queue is always removed.
		if conn.IsClosed() {
			return
		}
		cleanupCh, cerr := conn.Channel()
		if cerr != nil {
			return
		}
		defer cleanupCh.Close()
		_, _ = cleanupCh.QueueDelete(queueName, false, false, false)
	}()

	routingKey := "skip-continue-key"
	if err := ch.QueueBind(queueName, routingKey, exchangeName, false, nil); err != nil {
		t.Fatalf("QueueBind failed: %v", err)
	}

	msgs, err := ch.Consume(queueName, "skip-continue-consumer", true, false, false, false, nil)
	if err != nil {
		t.Fatalf("Consume failed: %v", err)
	}
	_ = msgs

	// 2. Out-of-band: delete and redeclare the queue with a conflicting definition
	//    so that the client's recovery-time redeclare fails with PRECONDITION_FAILED.
	adminConn, err := DialConfig(amqpURL, Config{Locale: defaultLocale})
	if err != nil {
		t.Fatalf("admin DialConfig failed: %v", err)
	}
	adminCh, err := adminConn.Channel()
	if err != nil {
		t.Fatalf("admin Channel failed: %v", err)
	}
	if _, err := adminCh.QueueDelete(queueName, false, false, false); err != nil {
		t.Fatalf("admin QueueDelete failed: %v", err)
	}
	if _, err := adminCh.QueueDeclare(queueName, true, false, false, false, Table{"x-max-length": int32(99)}); err != nil {
		t.Fatalf("admin QueueDeclare (conflicting) failed: %v", err)
	}
	_ = adminCh.Close()
	_ = adminConn.Close()

	// 3. Register state change listener.
	stateChanged := make(chan *StateChanged, 10)
	conn.NotifyStateChange(stateChanged)

	// 4. Drop the connection.
	dropConnection(t, connectionName)

	// 5. Wait for recovery; 6. Assert the open transition carries skipped entities.
	timeout := time.After(30 * time.Second)
	for {
		select {
		case sc := <-stateChanged:
			t.Logf("Connection state changed: %s", sc)
			if sc.To != StateOpen {
				continue
			}
			if len(sc.SkippedTopologyEntities) == 0 {
				t.Fatalf("Expected SkippedTopologyEntities to be non-empty on StateOpen after skip-and-continue, but it was nil/empty")
			}
			t.Logf("Recovery succeeded with %d skipped topology entity/entities:", len(sc.SkippedTopologyEntities))
			for _, e := range sc.SkippedTopologyEntities {
				t.Logf("  - %s %q on channel %d: %v", e.EntityType, e.EntityName, e.ChannelID, e.Err)
			}
			// Verify at least one skipped entity is the conflicting queue.
			foundQueue := false
			for _, e := range sc.SkippedTopologyEntities {
				if e.EntityType == TopologyEntityQueue && e.EntityName == queueName {
					foundQueue = true
				}
			}
			if !foundQueue {
				t.Fatalf("Expected a skipped entity for queue %q but it was not found in SkippedTopologyEntities: %+v",
					queueName, sc.SkippedTopologyEntities)
			}
			return
		case <-timeout:
			t.Fatalf("Timeout waiting for connection to recover to StateOpen with skipped topology entities")
		}
	}
}

// countingTopologyRecovery wraps DefaultTopologyRecovery and counts how many
// times RecoverTopology is invoked, so a test can detect a self-sustaining
// recovery loop (a growing count) versus a single settled pass.
type countingTopologyRecovery struct {
	calls atomic.Int32
}

func (c *countingTopologyRecovery) RecoverTopology(conn *Connection, channels []*Channel) ([]TopologyRecoveryEntity, error) {
	c.calls.Add(1)
	return (&DefaultTopologyRecovery{}).RecoverTopology(conn, channels)
}

// TestConnectionRecoverySkipAndContinueNoInfiniteLoop verifies that skipping a
// permanently-failing topology entity settles the channel instead of looping
// forever.
//
// Regression for: a channel-level soft error (e.g. PRECONDITION_FAILED)
// raised while recoverConnectionTopology is already reopening/redeclaring a
// channel used to be re-delivered to watchChannel's long-lived NotifyClose
// listener, which started a second, independent Reconnect+RecoverTopology
// pass over the same still-conflicting entities. That pass hit the same
// broker error again, re-triggering the cycle roughly every notifyTimeout
// (5s) forever. Channel.recoveringTopology now suppresses that redundant
// trigger while an in-flight pass owns the channel.
func TestConnectionRecoverySkipAndContinueNoInfiniteLoop(t *testing.T) {
	counter := &countingTopologyRecovery{}

	conn, err := DialConfig(amqpURL, Config{
		Recovery: &Recovery{
			TopologyRecoveryMode: TopologyRecoveryAllEnabled,
			TopologyRecovery:     counter,
			OnTopologyEntityError: func(_ *Connection, _ TopologyRecoveryEntity) bool {
				return true // skip-and-continue
			},
		},
		Locale: defaultLocale,
	})
	if err != nil {
		t.Fatalf("DialConfig failed: %v", err)
	}
	defer conn.Close()

	ch1, err := conn.Channel()
	if err != nil {
		t.Fatalf("conn.Channel failed: %v", err)
	}
	defer ch1.Close()

	// Two queues on the same channel, both durable with an arg, so redeclaring
	// either during recovery can be made to fail with PRECONDITION_FAILED.
	q1, q2 := "test_no_infinite_loop_q1", "test_no_infinite_loop_q2"
	_, _ = ch1.QueueDelete(q1, false, false, false)
	_, _ = ch1.QueueDelete(q2, false, false, false)

	if _, err := ch1.QueueDeclare(q1, true, false, false, false, Table{"x-max-length": int32(10)}); err != nil {
		t.Fatalf("QueueDeclare q1 failed: %v", err)
	}
	if _, err := ch1.QueueDeclare(q2, true, false, false, false, Table{"x-max-length": int32(10)}); err != nil {
		t.Fatalf("QueueDeclare q2 failed: %v", err)
	}

	adminConn, err := DialConfig(amqpURL, Config{Locale: defaultLocale})
	if err != nil {
		t.Fatalf("admin DialConfig failed: %v", err)
	}
	defer adminConn.Close()
	adminCh, err := adminConn.Channel()
	if err != nil {
		t.Fatalf("admin Channel failed: %v", err)
	}
	defer func() {
		_, _ = adminCh.QueueDelete(q1, false, false, false)
		_, _ = adminCh.QueueDelete(q2, false, false, false)
	}()

	// Corrupt q1 and q2 out-of-band so that when ch1's own recovery pass
	// redeclares them (durable=true), the broker responds with
	// PRECONDITION_FAILED for both — a permanent, realistic conflict.
	for _, q := range []string{q1, q2} {
		if _, err := adminCh.QueueDelete(q, false, false, false); err != nil {
			t.Fatalf("admin QueueDelete %s failed: %v", q, err)
		}
		if _, err := adminCh.QueueDeclare(q, true, false, false, false, Table{"x-max-length": int32(99)}); err != nil {
			t.Fatalf("admin QueueDeclare(conflicting) %s failed: %v", q, err)
		}
	}

	stateChanged := make(chan *StateChanged, 20)
	ch1.NotifyStateChange(stateChanged)

	// Trigger a channel-level soft error UNRELATED to q1/q2 to close ch1 and
	// drive it through watchChannel -> Reconnect -> RecoverTopology, which
	// will hit the q1/q2 conflicts just planted.
	q3 := "test_no_infinite_loop_q3_trigger"
	_, _ = adminCh.QueueDelete(q3, false, false, false)
	if _, err := adminCh.QueueDeclare(q3, true, false, false, false, nil); err != nil {
		t.Fatalf("admin QueueDeclare q3 failed: %v", err)
	}
	defer func() { _, _ = adminCh.QueueDelete(q3, false, false, false) }()

	if _, err := ch1.QueueDeclare(q3, true, true /* mismatched auto-delete -> 406 */, false, false, nil); err == nil {
		t.Fatalf("expected ch1.QueueDeclare(q3) to fail with PRECONDITION_FAILED, got no error")
	}

	// Wait for the first recovery pass to settle back to StateOpen.
	timeout := time.After(15 * time.Second)
waitOpen:
	for {
		select {
		case sc := <-stateChanged:
			t.Logf("Channel state changed: %s", sc)
			if sc.To == StateOpen {
				break waitOpen
			}
		case <-timeout:
			t.Fatalf("Timeout waiting for channel to settle to StateOpen after skip-and-continue recovery")
		}
	}

	// Give any in-flight goroutines (e.g. shutdown's background fallback
	// delivery) a moment to finish before taking the first snapshot.
	time.Sleep(1 * time.Second)
	firstCount := counter.calls.Load()
	if firstCount == 0 {
		t.Fatalf("expected at least one RecoverTopology call, got 0")
	}

	// If watchChannel's listener were still re-triggering a redundant pass,
	// it would recur roughly every notifyTimeout (5s) since q1/q2 remain
	// permanently conflicting. Wait several multiples of that period and
	// confirm the call count does not grow.
	time.Sleep(3 * notifyTimeout)
	secondCount := counter.calls.Load()
	if secondCount != firstCount {
		t.Fatalf("RecoverTopology call count grew from %d to %d after settling — self-sustaining recovery loop detected", firstCount, secondCount)
	}

	if ch1.IsClosed() {
		t.Fatalf("expected ch1 to be open after settling, but it is closed")
	}
	t.Logf("Channel settled after %d RecoverTopology call(s), no further calls over %v", firstCount, 3*notifyTimeout)
}

// blockingTopologyRecovery wraps DefaultTopologyRecovery and holds an exclusive
// consumer on targetQueue for the duration of the recovery pass, so the
// recovery-time basic.consume for that queue fails with 403 ACCESS_REFUSED.
//
// The blocker is taken immediately before the pass and released immediately
// after, which makes the failure deterministic (no sleeps or timing windows) and
// guarantees the obstruction is gone before any subsequent recovery attempt.
// Anything that is still missing afterwards is missing because recovery forgot
// it, not because the broker is still refusing.
// RecoverTopology runs on an internal recovery goroutine that can outlive the
// test function, so it reports through Logger rather than testing.T, whose Logf
// panics once the test has returned.
type blockingTopologyRecovery struct {
	targetQueue string
	passes      atomic.Int32
}

func (b *blockingTopologyRecovery) RecoverTopology(conn *Connection, channels []*Channel) ([]TopologyRecoveryEntity, error) {
	// Only obstruct the first pass. Later passes run unobstructed so the test can
	// tell "permanently forgotten" from "still blocked".
	if b.passes.Add(1) == 1 {
		if blockerConn, err := DialConfig(amqpURL, Config{Locale: defaultLocale}); err != nil {
			Logger.Printf("test blocker: DialConfig failed: %v", err)
		} else {
			// Release as soon as this recovery pass returns, so the next attempt
			// is unobstructed.
			defer func() { _ = blockerConn.Close() }()

			if blockerCh, err := blockerConn.Channel(); err != nil {
				Logger.Printf("test blocker: Channel failed: %v", err)
			} else if _, err := blockerCh.Consume(b.targetQueue, "recovery-blocker", true,
				true /* exclusive */, false, false, nil); err != nil {
				Logger.Printf("test blocker: Consume failed: %v", err)
			}
		}
	}

	return (&DefaultTopologyRecovery{}).RecoverTopology(conn, channels)
}

// TestConnectionRecoveryConsumerNotForgottenAfterFailedResubscribe verifies that a
// consumer whose recovery-time basic.consume fails is still known to the client
// afterwards, so a later recovery attempt can re-subscribe it.
//
// recoverConnectionTopology step 5 iterates ch.consumers.configs, and on failure
// calls ch.consumers.cancel(tag), which deletes configs[tag] and closes the
// caller's delivery channel. Because configs is the only record of a consumer
// (there is no recordConsumer counterpart to recordExchange/recordQueue/
// recordBinding), that deletion erases the consumer from the very map step 5
// iterates. Steps 1-4 only log, skip, and reopen the channel, keeping their
// records so a failed entity is retried on the next attempt; step 5 is the only
// step that destroys its own retry source.
//
// Consequence: a single transient failure on one basic.consume loses the consumer
// permanently, even though the obstruction was momentary and later attempts would
// succeed. Recovery reports success and the connection and channel stay open,
// while the queue is no longer consumed.
//
// Note that the loss is reported rather than truly silent: NotifyCancel listeners
// fire, the delivery channel is closed, and the entity appears in
// SkippedTopologyEntities. The cancel was added deliberately on that basis, so
// that an application is told to re-Consume() instead of the library reviving the
// consumer later.
//
// The reason to retry instead is that a failed re-subscribe is not a
// cancellation, and the reference clients agree. Neither the Java nor the .NET
// client removes a recorded consumer when the recovery-time basic.consume fails;
// both report it through their topology recovery exception handler and keep the
// record, and Java has explicit retry machinery for this case
// (TopologyRecoveryRetryLogic.RECOVER_CONSUMER). Both remove the record only on a
// client-initiated basic.cancel or channel teardown. A broker-sent basic.cancel
// remains a cancellation here too; see dispatch().
func TestConnectionRecoveryConsumerNotForgottenAfterFailedResubscribe(t *testing.T) {
	connectionName := "test-recovery-consumer-not-forgotten"
	properties := NewConnectionProperties()
	properties.SetClientConnectionName(connectionName)

	queueName := "test_consumer_not_forgotten_q"
	consumerTag := "consumer-not-forgotten-tag"

	blocker := &blockingTopologyRecovery{targetQueue: queueName}

	conn, err := DialConfig(amqpURL, Config{
		Recovery: &Recovery{
			TopologyRecoveryMode: TopologyRecoveryAllEnabled,
			TopologyRecovery:     blocker,
			OnTopologyEntityError: func(_ *Connection, _ TopologyRecoveryEntity) bool {
				return true // skip-and-continue, the default behaviour
			},
		},
		Locale:     defaultLocale,
		Properties: properties,
	})
	if err != nil {
		t.Fatalf("DialConfig failed: %v", err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		t.Fatalf("Channel creation failed: %v", err)
	}
	defer ch.Close()

	// Durable, non-exclusive, not auto-delete: the queue must outlive the
	// connection drop so the consumer is the only thing that can go missing.
	// Delete first in case an earlier failed run left it behind with a different
	// definition.
	_, _ = ch.QueueDelete(queueName, false, false, false)
	if _, err := ch.QueueDeclare(queueName, true, false, false, false, nil); err != nil {
		t.Fatalf("QueueDeclare failed: %v", err)
	}
	defer func() {
		cleanupConn, cerr := DialConfig(amqpURL, Config{Locale: defaultLocale})
		if cerr != nil {
			return
		}
		defer cleanupConn.Close()
		cleanupCh, cerr := cleanupConn.Channel()
		if cerr != nil {
			return
		}
		defer cleanupCh.Close()
		_, _ = cleanupCh.QueueDelete(queueName, false, false, false)
	}()

	// Exclusive consumer, so the blocker's exclusive consume during recovery is
	// refused with 403 ACCESS_REFUSED.
	deliveries, err := ch.Consume(queueName, consumerTag, true, true /* exclusive */, false, false, nil)
	if err != nil {
		t.Fatalf("Consume failed: %v", err)
	}

	// Sanity check: delivery works before recovery, so a later failure to
	// deliver cannot be blamed on a broken fixture.
	if err := ch.Publish("", queueName, false, false, Publishing{Body: []byte("before")}); err != nil {
		t.Fatalf("Publish (pre-recovery) failed: %v", err)
	}
	select {
	case d, ok := <-deliveries:
		if !ok {
			t.Fatalf("delivery channel closed before recovery")
		}
		t.Logf("pre-recovery delivery received: %q", d.Body)
	case <-time.After(10 * time.Second):
		t.Fatalf("no pre-recovery delivery; test fixture is wrong")
	}

	stateChanged := make(chan *StateChanged, 20)
	conn.NotifyStateChange(stateChanged)

	// Drop the connection to drive a full recovery pass, which the wrapper above
	// obstructs for the consumer only.
	dropConnection(t, connectionName)

	// Wait for recovery to settle, and confirm the consumer really was the thing
	// that failed. Without this the test could pass vacuously if the blocker
	// never won the race.
	var skippedConsumerSeen bool
	timeout := time.After(60 * time.Second)
waitOpen:
	for {
		select {
		case sc := <-stateChanged:
			t.Logf("Connection state changed: %s", sc)
			for _, e := range sc.SkippedTopologyEntities {
				t.Logf("  skipped: %s %q on channel %d: %v", e.EntityType, e.EntityName, e.ChannelID, e.Err)
				if e.EntityType == TopologyEntityConsumer && e.EntityName == consumerTag {
					skippedConsumerSeen = true
				}
			}
			if sc.To == StateOpen {
				break waitOpen
			}
		case <-timeout:
			t.Fatalf("Timeout waiting for connection to recover to StateOpen")
		}
	}

	if !skippedConsumerSeen {
		t.Skipf("consumer re-subscribe was not obstructed (blocker lost the race); nothing to assert")
	}
	t.Logf("consumer %q was skipped during recovery, as intended", consumerTag)

	// The blocker released exclusivity when that recovery pass returned, so
	// nothing stands in the way of re-subscribing the consumer now.
	if conn.IsClosed() {
		t.Fatalf("connection is closed after recovery reported StateOpen")
	}
	if ch.IsClosed() {
		t.Fatalf("channel is closed after recovery reported StateOpen")
	}

	// Force a second, entirely unobstructed reconnect. Every other entity type
	// keeps its topology record on failure and is retried here; the consumer
	// must be too.
	dropConnection(t, connectionName)
	waitForConnectionOpen(t, stateChanged)
	time.Sleep(2 * time.Second)

	ch.consumers.Lock()
	_, cfgFound := ch.consumers.configs[consumerTag]
	ch.consumers.Unlock()
	if !cfgFound {
		t.Errorf("consumer %q was forgotten: ch.consumers.configs no longer has an entry for it, "+
			"so no later recovery attempt can ever re-subscribe it", consumerTag)
	}

	// The decisive, behavioural assertion: is the queue being consumed again?
	pubConn, err := DialConfig(amqpURL, Config{Locale: defaultLocale})
	if err != nil {
		t.Fatalf("publisher DialConfig failed: %v", err)
	}
	defer pubConn.Close()
	pubCh, err := pubConn.Channel()
	if err != nil {
		t.Fatalf("publisher Channel failed: %v", err)
	}
	defer pubCh.Close()

	if err := pubCh.Publish("", queueName, false, false, Publishing{Body: []byte("after")}); err != nil {
		t.Fatalf("Publish (post-recovery) failed: %v", err)
	}

	select {
	case d, ok := <-deliveries:
		if !ok {
			t.Fatalf("delivery channel was closed by recovery: the consumer is gone even though "+
				"the connection and channel are both open, so queue %q is no longer consumed",
				queueName)
		}
		t.Logf("post-recovery delivery received: %q", d.Body)
	case <-time.After(15 * time.Second):
		t.Fatalf("no post-recovery delivery: queue %q is no longer consumed on an open connection",
			queueName)
	}
}

// redeclareQueueConflicting replaces queue out of band with a different
// x-max-length, so that its recovery-time redeclare fails with PRECONDITION_FAILED.
func redeclareQueueConflicting(t *testing.T, queue string) {
	t.Helper()
	adminConn, err := DialConfig(amqpURL, Config{Locale: defaultLocale})
	if err != nil {
		t.Fatalf("admin DialConfig failed: %v", err)
	}
	defer adminConn.Close()
	adminCh, err := adminConn.Channel()
	if err != nil {
		t.Fatalf("admin Channel failed: %v", err)
	}
	if _, err := adminCh.QueueDelete(queue, false, false, false); err != nil {
		t.Fatalf("admin QueueDelete failed: %v", err)
	}
	if _, err := adminCh.QueueDeclare(queue, true, false, false, false, Table{"x-max-length": int32(99)}); err != nil {
		t.Fatalf("admin QueueDeclare failed: %v", err)
	}
}

func deleteQueueOutOfBand(t *testing.T, queue string) {
	adminConn, err := DialConfig(amqpURL, Config{Locale: defaultLocale})
	if err != nil {
		t.Logf("cleanup: admin DialConfig failed: %v", err)
		return
	}
	defer adminConn.Close()
	adminCh, err := adminConn.Channel()
	if err != nil {
		t.Logf("cleanup: admin Channel failed: %v", err)
		return
	}
	if _, err := adminCh.QueueDelete(queue, false, false, false); err != nil {
		t.Logf("cleanup: QueueDelete %s failed: %v", queue, err)
	}
}

// TestConnectionRecoveryCloseFromTopologyEntityError tests that Connection.Close()
// called from OnTopologyEntityError returns, aborts recovery, and leaves the
// connection closed.
func TestConnectionRecoveryCloseFromTopologyEntityError(t *testing.T) {
	connectionName := "test-connection-recovery-close-from-callback"
	queueName := "test_close_from_callback_q"
	defer deleteQueueOutOfBand(t, queueName)

	properties := NewConnectionProperties()
	properties.SetClientConnectionName(connectionName)
	closeReturned := make(chan error, 1)
	conn, err := DialConfig(amqpURL, Config{
		Locale:     defaultLocale,
		Properties: properties,
		Recovery: &Recovery{
			ReconnectionConfig: &ReconnectionConfig{MaxRetryCount: 3, RetryInterval: 200 * time.Millisecond},
			OnTopologyEntityError: func(c *Connection, _ TopologyRecoveryEntity) bool {
				select {
				case closeReturned <- c.Close():
				default:
				}
				return false
			},
		},
	})
	if err != nil {
		t.Fatalf("DialConfig failed: %v", err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		t.Fatalf("Channel failed: %v", err)
	}
	if _, err := ch.QueueDeclare(queueName, true, false, false, false, Table{"x-max-length": int32(10)}); err != nil {
		t.Fatalf("QueueDeclare failed: %v", err)
	}
	redeclareQueueConflicting(t, queueName)

	states := make(chan *StateChanged, 16)
	conn.NotifyStateChange(states)

	dropConnection(t, connectionName)

	select {
	case err := <-closeReturned:
		t.Logf("Close() inside OnTopologyEntityError returned: %v", err)
	case <-time.After(30 * time.Second):
		t.Fatalf("Close() inside OnTopologyEntityError did not return")
	}

	deadline := time.After(10 * time.Second)
	for {
		select {
		case sc := <-states:
			if sc.To == StateOpen {
				t.Fatalf("connection recovered after Close() was called: %s", sc)
			}
			if sc.To != StateClosed {
				continue
			}
			if !conn.IsClosed() {
				t.Fatalf("connection reached StateClosed but IsClosed() is false")
			}
			if err := conn.Close(); err != ErrClosed {
				t.Fatalf("expected ErrClosed from Close() on a closed connection, got %v", err)
			}
			return
		case <-deadline:
			t.Fatalf("connection did not reach StateClosed, state=%s", conn.lifeCycle.State())
		}
	}
}

type notifyingChannelRecovery struct {
	DefaultConnectionRecovery
	channelDone chan struct{}
}

func (r *notifyingChannelRecovery) OnChannelClose(ch *Channel, err *Error) {
	r.DefaultConnectionRecovery.OnChannelClose(ch, err)
	r.channelDone <- struct{}{}
}

// TestChannelRecoveryConnectionCloseFromTopologyEntityError tests that
// Connection.Close() called from OnTopologyEntityError during a channel-level
// recovery leaves the channel closed, even when the callback returns true.
func TestChannelRecoveryConnectionCloseFromTopologyEntityError(t *testing.T) {
	queueName := "test_channel_recovery_connection_close_from_callback_q"
	defer deleteQueueOutOfBand(t, queueName)

	closeReturned := make(chan error, 1)
	connRecovery := &notifyingChannelRecovery{channelDone: make(chan struct{}, 1)}
	conn, err := DialConfig(amqpURL, Config{
		Locale: defaultLocale,
		Recovery: &Recovery{
			ReconnectionConfig: &ReconnectionConfig{MaxRetryCount: 3, RetryInterval: 200 * time.Millisecond},
			ConnectionRecovery: connRecovery,
			OnTopologyEntityError: func(c *Connection, _ TopologyRecoveryEntity) bool {
				select {
				case closeReturned <- c.Close():
				default:
				}
				return true
			},
		},
	})
	if err != nil {
		t.Fatalf("DialConfig failed: %v", err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		t.Fatalf("Channel failed: %v", err)
	}
	if _, err := ch.QueueDeclare(queueName, true, false, false, false, Table{"x-max-length": int32(10)}); err != nil {
		t.Fatalf("QueueDeclare failed: %v", err)
	}
	redeclareQueueConflicting(t, queueName)

	states := make(chan *StateChanged, 16)
	ch.NotifyStateChange(states)

	// A NOT_FOUND soft error starts channel-level recovery.
	if _, err := ch.QueueDeclarePassive("test_channel_recovery_missing_q", false, false, false, false, nil); err == nil {
		t.Fatalf("expected QueueDeclarePassive on a missing queue to fail")
	}

	select {
	case <-connRecovery.channelDone:
	case <-time.After(30 * time.Second):
		t.Fatalf("channel recovery did not finish")
	}
	select {
	case err := <-closeReturned:
		t.Logf("Close() inside OnTopologyEntityError returned: %v", err)
	default:
		t.Fatalf("OnTopologyEntityError was not called")
	}

	closed := false
drain:
	for {
		select {
		case sc, ok := <-states:
			if !ok {
				break drain
			}
			if closed && sc.To == StateReconnecting {
				t.Fatalf("channel moved to StateReconnecting after StateClosed")
			}
			if sc.To == StateClosed {
				closed = true
			}
		case <-time.After(time.Second):
			break drain
		}
	}
	if s := ch.lifeCycle.State(); s != StateClosed {
		t.Fatalf("expected channel in StateClosed, got %s", s)
	}
}

// TestConnectionRecoveryChannelCloseFromTopologyEntityError tests that
// Channel.Close() called from OnTopologyEntityError on the failing channel closes
// its consumer and NotifyClose listeners, and recovery completes.
func TestConnectionRecoveryChannelCloseFromTopologyEntityError(t *testing.T) {
	connectionName := "test-connection-recovery-channel-close-from-callback"
	queueName := "test_channel_close_from_callback_q"
	defer deleteQueueOutOfBand(t, queueName)

	properties := NewConnectionProperties()
	properties.SetClientConnectionName(connectionName)
	var chRef atomic.Pointer[Channel]
	chCloseErrs := make(chan error, 16)
	conn, err := DialConfig(amqpURL, Config{
		Locale:     defaultLocale,
		Properties: properties,
		Recovery: &Recovery{
			ReconnectionConfig: &ReconnectionConfig{MaxRetryCount: 3, RetryInterval: 200 * time.Millisecond},
			OnTopologyEntityError: func(_ *Connection, _ TopologyRecoveryEntity) bool {
				select {
				case chCloseErrs <- chRef.Load().Close():
				default:
				}
				return true
			},
		},
	})
	if err != nil {
		t.Fatalf("DialConfig failed: %v", err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		t.Fatalf("Channel failed: %v", err)
	}
	chRef.Store(ch)
	if _, err := ch.QueueDeclare(queueName, true, false, false, false, Table{"x-max-length": int32(10)}); err != nil {
		t.Fatalf("QueueDeclare failed: %v", err)
	}
	redeclareQueueConflicting(t, queueName)
	msgs, err := ch.Consume(queueName, "channel-close-from-callback-consumer", true, false, false, false, nil)
	if err != nil {
		t.Fatalf("Consume failed: %v", err)
	}
	chClosed := ch.NotifyClose(make(chan *Error, 1))
	states := make(chan *StateChanged, 16)
	conn.NotifyStateChange(states)

	dropConnection(t, connectionName)

	deadline := time.After(30 * time.Second)
waitOpen:
	for {
		select {
		case sc := <-states:
			if sc.To == StateOpen {
				break waitOpen
			}
		case <-deadline:
			t.Fatalf("connection did not reach StateOpen")
		}
	}

	select {
	case err := <-chCloseErrs:
		t.Logf("Channel.Close() inside OnTopologyEntityError returned: %v", err)
	default:
		t.Fatalf("OnTopologyEntityError was not called")
	}
	if !ch.IsClosed() {
		t.Fatalf("channel is not closed after Close() in OnTopologyEntityError")
	}

	select {
	case _, ok := <-msgs:
		if ok {
			t.Fatalf("unexpected delivery on a closed channel")
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("consumer delivery channel not closed")
	}
	// The listener may hold the CONNECTION_FORCED error from the drop first.
	listenerDeadline := time.After(3 * time.Second)
	for {
		select {
		case _, ok := <-chClosed:
			if !ok {
				return
			}
		case <-listenerDeadline:
			t.Fatalf("channel NotifyClose listener not closed")
		}
	}
}

// TestConnectionRecoveryChannelCloseFromTopologyEntityErrorSkipsRemaining tests
// that after OnTopologyEntityError closes the channel, the channel's remaining
// consumers do not invoke the callback again.
func TestConnectionRecoveryChannelCloseFromTopologyEntityErrorSkipsRemaining(t *testing.T) {
	connectionName := "test-connection-recovery-channel-close-skips-remaining"
	queueName := "test_channel_close_skips_remaining_q"
	defer deleteQueueOutOfBand(t, queueName)

	adminConn, err := DialConfig(amqpURL, Config{Locale: defaultLocale})
	if err != nil {
		t.Fatalf("admin DialConfig failed: %v", err)
	}
	defer adminConn.Close()
	adminCh, err := adminConn.Channel()
	if err != nil {
		t.Fatalf("admin Channel failed: %v", err)
	}
	// Declared out of band so that recovery does not redeclare it.
	if _, err := adminCh.QueueDeclare(queueName, true, false, false, false, nil); err != nil {
		t.Fatalf("admin QueueDeclare failed: %v", err)
	}

	properties := NewConnectionProperties()
	properties.SetClientConnectionName(connectionName)
	var chRef atomic.Pointer[Channel]
	var calls atomic.Int32
	conn, err := DialConfig(amqpURL, Config{
		Locale:     defaultLocale,
		Properties: properties,
		Recovery: &Recovery{
			ReconnectionConfig: &ReconnectionConfig{MaxRetryCount: 3, RetryInterval: 2 * time.Second},
			OnTopologyEntityError: func(_ *Connection, e TopologyRecoveryEntity) bool {
				calls.Add(1)
				t.Logf("OnTopologyEntityError: %v", e)
				_ = chRef.Load().Close()
				return true
			},
		},
	})
	if err != nil {
		t.Fatalf("DialConfig failed: %v", err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		t.Fatalf("Channel failed: %v", err)
	}
	chRef.Store(ch)
	for _, tag := range []string{"skips-remaining-a", "skips-remaining-b"} {
		if _, err := ch.Consume(queueName, tag, true, false, false, false, nil); err != nil {
			t.Fatalf("Consume %s failed: %v", tag, err)
		}
	}
	states := make(chan *StateChanged, 16)
	conn.NotifyStateChange(states)

	dropConnection(t, connectionName)
	// Recovery waits RetryInterval before redialing, so basic.consume then fails with NOT_FOUND.
	if _, err := adminCh.QueueDelete(queueName, false, false, false); err != nil {
		t.Fatalf("admin QueueDelete failed: %v", err)
	}

	deadline := time.After(30 * time.Second)
	for {
		select {
		case sc := <-states:
			if sc.To != StateOpen {
				continue
			}
			if n := calls.Load(); n != 1 {
				t.Fatalf("expected OnTopologyEntityError to be called once, got %d", n)
			}
			if n := len(sc.SkippedTopologyEntities); n != 1 {
				t.Fatalf("expected 1 skipped entity, got %d: %v", n, sc.SkippedTopologyEntities)
			}
			return
		case <-deadline:
			t.Fatalf("connection did not reach StateOpen")
		}
	}
}

// TestConnectionRecoveryStaleDeliveryTagAck covers
// https://github.com/rabbitmq/amqp091-go/issues/428: delivery tags restart at
// 1 on the recovered broker session, so acknowledging a delivery received
// before recovery must not acknowledge the new delivery that holds the same
// broker tag.
func TestConnectionRecoveryStaleDeliveryTagAck(t *testing.T) {
	for _, tc := range []struct {
		name string
		ack  func(d Delivery) error
	}{
		{"Ack", func(d Delivery) error { return d.Ack(false) }},
		{"AckMultiple", func(d Delivery) error { return d.Ack(true) }},
		{"NackMultiple", func(d Delivery) error { return d.Nack(true, false) }},
		{"Reject", func(d Delivery) error { return d.Reject(false) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			connectionName := "test-connection-recovery-stale-tag-" + tc.name
			queueName := "recovery_stale_tag_" + tc.name

			admin := integrationConnection(t, connectionName+"-admin")
			defer admin.Close()
			adminCh, err := admin.Channel()
			if err != nil {
				t.Fatalf("admin channel: %v", err)
			}
			_, _ = adminCh.QueueDelete(queueName, false, false, false)
			if _, err := adminCh.QueueDeclare(queueName, true, false, false, false, nil); err != nil {
				t.Fatalf("QueueDeclare: %v", err)
			}
			defer func() { _, _ = adminCh.QueueDelete(queueName, false, false, false) }()
			publish := func(body string) {
				if err := adminCh.Publish("", queueName, false, false, Publishing{Body: []byte(body)}); err != nil {
					t.Fatalf("publish %s: %v", body, err)
				}
			}

			properties := NewConnectionProperties()
			properties.SetClientConnectionName(connectionName)
			conn, err := DialConfig(amqpURL, Config{
				Recovery: &Recovery{
					ReconnectionConfig: &ReconnectionConfig{MaxRetryCount: 5, RetryInterval: time.Second},
				},
				Locale:     defaultLocale,
				Properties: properties,
			})
			if err != nil {
				t.Fatalf("DialConfig: %v", err)
			}
			defer conn.Close()

			ch, err := conn.Channel()
			if err != nil {
				t.Fatalf("Channel: %v", err)
			}
			deliveries, err := ch.Consume(queueName, "", false, false, false, false, nil)
			if err != nil {
				t.Fatalf("Consume: %v", err)
			}
			recv := func() Delivery {
				t.Helper()
				select {
				case d := <-deliveries:
					t.Logf("received %s tag=%d redelivered=%v", d.Body, d.DeliveryTag, d.Redelivered)
					return d
				case <-time.After(10 * time.Second):
					t.Fatalf("timeout waiting for delivery")
				}
				return Delivery{}
			}

			publish("A")
			publish("B")
			publish("C")
			a, b, staleC := recv(), recv(), recv()
			if err := a.Ack(false); err != nil {
				t.Fatalf("ack A: %v", err)
			}
			if err := b.Ack(false); err != nil {
				t.Fatalf("ack B: %v", err)
			}
			// The broker handles a channel's frames in order, so this reply
			// guarantees the acks above are applied before the connection drops.
			if _, err := ch.QueueDeclarePassive(queueName, true, false, false, false, nil); err != nil {
				t.Fatalf("QueueDeclarePassive: %v", err)
			}

			stateChanged := make(chan *StateChanged, 10)
			conn.NotifyStateChange(stateChanged)
			chanStateChanged := make(chan *StateChanged, 10)
			ch.NotifyStateChange(chanStateChanged)
			dropConnection(t, connectionName)
			waitForConnectionOpen(t, stateChanged)
			waitForChannelOpen(t, chanStateChanged)

			redeliveredC := recv()
			publish("D")
			publish("E")
			d, e := recv(), recv()
			if string(redeliveredC.Body) != "C" || string(d.Body) != "D" || string(e.Body) != "E" {
				t.Fatalf("unexpected post-recovery deliveries: %s %s %s", redeliveredC.Body, d.Body, e.Body)
			}
			if e.DeliveryTag <= staleC.DeliveryTag {
				t.Fatalf("post-recovery tag %d is not above pre-recovery tag %d", e.DeliveryTag, staleC.DeliveryTag)
			}

			if err := tc.ack(staleC); err != nil {
				t.Fatalf("stale acknowledgement: %v", err)
			}

			// Closing the channel requeues everything still unacknowledged.
			if err := ch.Close(); err != nil {
				t.Fatalf("channel close: %v", err)
			}
			var remaining []string
			deadline := time.Now().Add(5 * time.Second)
			for len(remaining) < 3 && time.Now().Before(deadline) {
				m, ok, err := adminCh.Get(queueName, true)
				if err != nil {
					t.Fatalf("Get: %v", err)
				}
				if !ok {
					time.Sleep(100 * time.Millisecond)
					continue
				}
				remaining = append(remaining, string(m.Body))
			}
			sort.Strings(remaining)
			if got := strings.Join(remaining, ","); got != "C,D,E" {
				t.Fatalf("messages left in queue = [%s], want [C,D,E]: the stale acknowledgement reached a post-recovery delivery", got)
			}
		})
	}
}

// TestConnectionRecoveryNoWaitRedeclareRejected verifies that when the
// recovery-time redeclare of an entity originally declared with noWait is
// rejected, it is reported through OnTopologyEntityError, which requires the
// replay to wait for the reply.
func TestConnectionRecoveryNoWaitRedeclareRejected(t *testing.T) {
	const consumerQueue = "test_nowait_rejected_consumer_q"

	// Each setup declares an entity with noWait on ch and makes its replay
	// fail, using admin for everything that must not be recorded. The passive
	// declares wait until the broker has processed the noWait method.
	cases := []struct {
		name       string
		entityType TopologyRecoveryEntityType
		setup      func(t *testing.T, ch, admin *Channel) (cleanup func())
	}{
		{
			name:       "queue",
			entityType: TopologyEntityQueue,
			setup: func(t *testing.T, ch, admin *Channel) func() {
				q := "test_nowait_rejected_q"
				_, _ = admin.QueueDelete(q, false, false, false)
				if _, err := ch.QueueDeclare(q, true, false, false, true, Table{"x-max-length": int32(10)}); err != nil {
					t.Fatalf("QueueDeclare failed: %v", err)
				}
				if _, err := ch.QueueDeclarePassive(q, true, false, false, false, nil); err != nil {
					t.Fatalf("QueueDeclarePassive failed: %v", err)
				}
				if _, err := admin.QueueDelete(q, false, false, false); err != nil {
					t.Fatalf("admin QueueDelete failed: %v", err)
				}
				if _, err := admin.QueueDeclare(q, true, false, false, false, Table{"x-max-length": int32(99)}); err != nil {
					t.Fatalf("admin QueueDeclare (conflicting) failed: %v", err)
				}
				return func() { _, _ = admin.QueueDelete(q, false, false, false) }
			},
		},
		{
			name:       "exchange",
			entityType: TopologyEntityExchange,
			setup: func(t *testing.T, ch, admin *Channel) func() {
				ex := "test_nowait_rejected_ex"
				_ = admin.ExchangeDelete(ex, false, false)
				if err := ch.ExchangeDeclare(ex, "direct", true, false, false, true, nil); err != nil {
					t.Fatalf("ExchangeDeclare failed: %v", err)
				}
				if err := ch.ExchangeDeclarePassive(ex, "direct", true, false, false, false, nil); err != nil {
					t.Fatalf("ExchangeDeclarePassive failed: %v", err)
				}
				if err := admin.ExchangeDelete(ex, false, false); err != nil {
					t.Fatalf("admin ExchangeDelete failed: %v", err)
				}
				if err := admin.ExchangeDeclare(ex, "fanout", true, false, false, false, nil); err != nil {
					t.Fatalf("admin ExchangeDeclare (conflicting) failed: %v", err)
				}
				return func() { _ = admin.ExchangeDelete(ex, false, false) }
			},
		},
		{
			name:       "queue binding",
			entityType: TopologyEntityQueueBinding,
			setup: func(t *testing.T, ch, admin *Channel) func() {
				ex := "test_nowait_rejected_qb_ex"
				q := "test_nowait_rejected_qb_q"
				_ = admin.ExchangeDelete(ex, false, false)
				_, _ = admin.QueueDelete(q, false, false, false)
				if err := admin.ExchangeDeclare(ex, "direct", true, false, false, false, nil); err != nil {
					t.Fatalf("admin ExchangeDeclare failed: %v", err)
				}
				if _, err := admin.QueueDeclare(q, true, false, false, false, nil); err != nil {
					t.Fatalf("admin QueueDeclare failed: %v", err)
				}
				if err := ch.QueueBind(q, "k", ex, true, nil); err != nil {
					t.Fatalf("QueueBind failed: %v", err)
				}
				if _, err := ch.QueueDeclarePassive(q, true, false, false, false, nil); err != nil {
					t.Fatalf("QueueDeclarePassive failed: %v", err)
				}
				if err := admin.ExchangeDelete(ex, false, false); err != nil {
					t.Fatalf("admin ExchangeDelete failed: %v", err)
				}
				return func() { _, _ = admin.QueueDelete(q, false, false, false) }
			},
		},
		{
			name:       "exchange binding",
			entityType: TopologyEntityExchangeBinding,
			setup: func(t *testing.T, ch, admin *Channel) func() {
				src := "test_nowait_rejected_eb_src"
				dst := "test_nowait_rejected_eb_dst"
				for _, ex := range []string{src, dst} {
					_ = admin.ExchangeDelete(ex, false, false)
					if err := admin.ExchangeDeclare(ex, "direct", true, false, false, false, nil); err != nil {
						t.Fatalf("admin ExchangeDeclare failed: %v", err)
					}
				}
				if err := ch.ExchangeBind(dst, "k", src, true, nil); err != nil {
					t.Fatalf("ExchangeBind failed: %v", err)
				}
				if err := ch.ExchangeDeclarePassive(dst, "direct", true, false, false, false, nil); err != nil {
					t.Fatalf("ExchangeDeclarePassive failed: %v", err)
				}
				if err := admin.ExchangeDelete(src, false, false); err != nil {
					t.Fatalf("admin ExchangeDelete failed: %v", err)
				}
				return func() { _ = admin.ExchangeDelete(dst, false, false) }
			},
		},
		{
			// The queue is deleted after the connection is dropped (below): while
			// the consumer is live the broker would cancel it and the client
			// would forget it.
			name:       "consumer",
			entityType: TopologyEntityConsumer,
			setup: func(t *testing.T, ch, admin *Channel) func() {
				_, _ = admin.QueueDelete(consumerQueue, false, false, false)
				if _, err := admin.QueueDeclare(consumerQueue, true, false, false, false, nil); err != nil {
					t.Fatalf("admin QueueDeclare failed: %v", err)
				}
				if _, err := ch.Consume(consumerQueue, "test-nowait-rejected-consumer", true, false, false, true, nil); err != nil {
					t.Fatalf("Consume failed: %v", err)
				}
				if _, err := ch.QueueDeclarePassive(consumerQueue, true, false, false, false, nil); err != nil {
					t.Fatalf("QueueDeclarePassive failed: %v", err)
				}
				return func() { _, _ = admin.QueueDelete(consumerQueue, false, false, false) }
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			connectionName := "test-connection-recovery-nowait-rejected-" + strings.ReplaceAll(tc.name, " ", "-")
			properties := NewConnectionProperties()
			properties.SetClientConnectionName(connectionName)

			// Hold the reconnect until the post-drop setup has reached the broker.
			redial := make(chan struct{})
			var releaseOnce sync.Once
			release := func() { releaseOnce.Do(func() { close(redial) }) }
			var dials atomic.Int32
			gatedDial := func(network, addr string) (net.Conn, error) {
				if dials.Add(1) > 1 {
					<-redial
				}
				return DefaultDial(defaultConnectionTimeout)(network, addr)
			}
			reported := make(chan TopologyRecoveryEntity, 100)
			conn, err := DialConfig(amqpURL, Config{
				Recovery: &Recovery{
					ReconnectionConfig: &ReconnectionConfig{MaxRetryCount: 5, RetryInterval: 100 * time.Millisecond},
					OnTopologyEntityError: func(_ *Connection, e TopologyRecoveryEntity) bool {
						select {
						case reported <- e:
						default:
						}
						return true
					},
				},
				Locale:     defaultLocale,
				Properties: properties,
				Dial:       gatedDial,
			})
			if err != nil {
				t.Fatalf("DialConfig failed: %v", err)
			}
			defer conn.Close()
			defer release()

			ch, err := conn.Channel()
			if err != nil {
				t.Fatalf("Channel creation failed: %v", err)
			}

			adminConn, err := DialConfig(amqpURL, Config{Locale: defaultLocale})
			if err != nil {
				t.Fatalf("admin DialConfig failed: %v", err)
			}
			defer adminConn.Close()
			adminCh, err := adminConn.Channel()
			if err != nil {
				t.Fatalf("admin Channel failed: %v", err)
			}
			defer tc.setup(t, ch, adminCh)()

			stateChanged := make(chan *StateChanged, 10)
			conn.NotifyStateChange(stateChanged)
			dropConnection(t, connectionName)
			if tc.entityType == TopologyEntityConsumer {
				if _, err := adminCh.QueueDelete(consumerQueue, false, false, false); err != nil {
					t.Fatalf("admin QueueDelete failed: %v", err)
				}
			}
			release()
			waitForConnectionOpen(t, stateChanged)

			select {
			case e := <-reported:
				if e.EntityType != tc.entityType {
					t.Fatalf("Expected OnTopologyEntityError for a %s, got %s %q: %v", tc.entityType, e.EntityType, e.EntityName, e.Err)
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("OnTopologyEntityError was not called for the rejected noWait %s", tc.entityType)
			}

			if ch.IsClosed() {
				t.Fatalf("Channel is closed after recovery")
			}
			if err := ch.ExchangeDeclarePassive("amq.direct", "direct", true, false, false, false, nil); err != nil {
				t.Fatalf("Channel is not usable after recovery: %v", err)
			}
		})
	}
}

// TestConnectionRecoveryNoWaitServerNamedQueue verifies that a server-named
// queue first declared with noWait is recovered, and that it and the ""
// bindings of every channel stay recorded as "". Later recoveries and
// QueueDelete("") rely on that record.
func TestConnectionRecoveryNoWaitServerNamedQueue(t *testing.T) {
	connectionName := "test-connection-recovery-nowait-server-named-queue"
	properties := NewConnectionProperties()
	properties.SetClientConnectionName(connectionName)

	conn, err := DialConfig(amqpURL, Config{
		Recovery: &Recovery{
			ReconnectionConfig: &ReconnectionConfig{MaxRetryCount: 5, RetryInterval: 100 * time.Millisecond},
		},
		Locale:     defaultLocale,
		Properties: properties,
	})
	if err != nil {
		t.Fatalf("DialConfig failed: %v", err)
	}
	defer conn.Close()

	ch1, err := conn.Channel()
	if err != nil {
		t.Fatalf("Channel creation failed: %v", err)
	}
	ch2, err := conn.Channel()
	if err != nil {
		t.Fatalf("Channel creation failed: %v", err)
	}

	routingKey1 := "test-nowait-server-named-key-1"
	if _, err := ch1.QueueDeclare("", false, false, true, true, nil); err != nil {
		t.Fatalf("QueueDeclare failed: %v", err)
	}
	if err := ch1.QueueBind("", routingKey1, "amq.direct", false, nil); err != nil {
		t.Fatalf("QueueBind failed: %v", err)
	}

	// On ch2, "" refers to ch2's last declared queue.
	queueName := "test_nowait_server_named_other_q"
	_, _ = ch2.QueueDelete(queueName, false, false, false)
	if _, err := ch2.QueueDeclare(queueName, true, false, false, false, nil); err != nil {
		t.Fatalf("QueueDeclare failed: %v", err)
	}
	defer func() { _, _ = ch2.QueueDelete(queueName, false, false, false) }()
	if err := ch2.QueueBind("", "test-nowait-server-named-key-2", "amq.direct", false, nil); err != nil {
		t.Fatalf("QueueBind failed: %v", err)
	}

	stateChanged := make(chan *StateChanged, 10)
	conn.NotifyStateChange(stateChanged)
	dropConnection(t, connectionName)
	waitForConnectionOpen(t, stateChanged)

	topology1 := ch1.TopologyConfiguration(false)
	if _, ok := topology1.Queues[""]; !ok || len(topology1.Queues) != 1 {
		t.Fatalf("Expected the queue to stay recorded as \"\", got %v", topology1.Queues)
	}
	if len(topology1.Bindings) != 1 || topology1.Bindings[0].Queue != "" {
		t.Fatalf("Expected the binding to stay recorded on queue \"\", got %v", topology1.Bindings)
	}
	topology2 := ch2.TopologyConfiguration(false)
	if len(topology2.Bindings) != 1 || topology2.Bindings[0].Queue != "" {
		t.Fatalf("Expected the binding on the second channel to stay recorded on queue \"\", got %v", topology2.Bindings)
	}

	if err := ch1.Confirm(false); err != nil {
		t.Fatalf("Confirm failed: %v", err)
	}
	confirmation, err := ch1.PublishWithDeferredConfirm("amq.direct", routingKey1, false, false, Publishing{Body: []byte("x")})
	if err != nil {
		t.Fatalf("Publish failed: %v", err)
	}
	if !confirmation.Wait() {
		t.Fatalf("Publish was not confirmed")
	}
	deliveries, err := ch1.Consume("", "", true, false, false, false, nil)
	if err != nil {
		t.Fatalf("Consume failed: %v", err)
	}
	select {
	case <-deliveries:
	case <-time.After(5 * time.Second):
		t.Fatalf("Expected the message to be routed to the server-named queue after recovery")
	}
}

// TestConnectionRecoveryUsesUpdatedSecret rotates a user's password, hands the
// new one to UpdateSecret and drops the connection: recovery has to log in
// with the new password.
func TestConnectionRecoveryUsesUpdatedSecret(t *testing.T) {
	const user = "test-recovery-updated-secret"
	ctl := func(args ...string) {
		t.Helper()
		if err := rabbitmqctl(t, args...); err != nil {
			t.Fatalf("rabbitmqctl %v: %v", args, err)
		}
	}
	uri, err := ParseURI(amqpURL)
	if err != nil {
		t.Fatalf("ParseURI failed: %v", err)
	}
	ctl("add_user", user, "old-secret")
	t.Cleanup(func() { _ = rabbitmqctl(t, "delete_user", user) })
	ctl("set_permissions", "-p", uri.Vhost, user, ".*", ".*", ".*")

	conn, err := DialConfig(amqpURL, Config{
		SASL: []Authentication{&PlainAuth{Username: user, Password: "old-secret"}},
		Recovery: &Recovery{
			ReconnectionConfig: &ReconnectionConfig{MaxRetryCount: 3, RetryInterval: 100 * time.Millisecond},
		},
		Vhost: uri.Vhost,
	})
	if err != nil {
		t.Fatalf("DialConfig failed: %v", err)
	}
	defer conn.Close()

	stateChanged := make(chan *StateChanged, 10)
	conn.NotifyStateChange(stateChanged)

	ctl("change_password", user, "new-secret")
	if err := conn.UpdateSecret("new-secret", "rotated"); err != nil {
		t.Fatalf("UpdateSecret failed: %v", err)
	}
	ctl("close_all_user_connections", user, "test")

	waitForConnectionOpen(t, stateChanged)
}

// deleteBeforeTopologyRecovery deletes queue through ch, on another
// connection, right before the first topology recovery pass, so that the
// consumer recorded on it fails to re-subscribe.
type deleteBeforeTopologyRecovery struct {
	ch    *Channel
	queue string
	once  sync.Once
	err   error
}

func (d *deleteBeforeTopologyRecovery) RecoverTopology(conn *Connection, channels []*Channel) ([]TopologyRecoveryEntity, error) {
	d.once.Do(func() {
		_, d.err = d.ch.QueueDelete(d.queue, false, false, false)
	})
	return (&DefaultTopologyRecovery{}).RecoverTopology(conn, channels)
}

func waitForRecoverySkipped(t *testing.T, states chan *StateChanged) []TopologyRecoveryEntity {
	t.Helper()
	timeout := time.After(30 * time.Second)
	for {
		select {
		case sc := <-states:
			t.Logf("Connection state changed: %s", sc)
			if sc.From == StateReconnecting && sc.To == StateOpen {
				return sc.SkippedTopologyEntities
			}
		case <-timeout:
			t.Fatal("Timeout waiting for connection recovery")
		}
	}
}

func assertOnlyConsumerSkipped(t *testing.T, skipped []TopologyRecoveryEntity, tag string) {
	t.Helper()
	var amqpErr *Error
	if len(skipped) != 1 || skipped[0].EntityType != TopologyEntityConsumer || skipped[0].EntityName != tag ||
		!errors.As(skipped[0].Err, &amqpErr) || amqpErr.Code != NotFound {
		t.Fatalf("Expected only consumer %s to be skipped with 404, got %v", tag, skipped)
	}
}

// TestConnectionRecoveryResubscribesConsumersCancelledByFailedConsumer checks
// that the consumers cancelled when a failed re-subscription closes their
// channel are re-subscribed on the reopened channel.
func TestConnectionRecoveryResubscribesConsumersCancelledByFailedConsumer(t *testing.T) {
	const (
		connName = "test-recovery-resubscribe-cancelled"
		prefix   = "test-recovery-resubscribe-cancelled-"
		badQueue = prefix + "bad-q"
		// Consumers are re-subscribed in tag order, so this one fails last.
		badTag   = prefix + "z-bad"
		healthyN = 10
	)
	healthyQueue := func(i int) string { return fmt.Sprintf("%sq-%02d", prefix, i) }

	admin := integrationConnection(t, connName+"-admin")
	defer admin.Close()
	adminCh, err := admin.Channel()
	if err != nil {
		t.Fatalf("Admin channel failed: %v", err)
	}
	queues := []string{badQueue}
	for i := 0; i < healthyN; i++ {
		queues = append(queues, healthyQueue(i))
	}
	for _, q := range queues {
		_, _ = adminCh.QueueDelete(q, false, false, false)
		if _, err := adminCh.QueueDeclare(q, true, false, false, false, nil); err != nil {
			t.Fatalf("QueueDeclare %s failed: %v", q, err)
		}
	}
	defer func() {
		for _, q := range queues {
			_, _ = adminCh.QueueDelete(q, false, false, false)
		}
	}()

	deleter := &deleteBeforeTopologyRecovery{ch: adminCh, queue: badQueue}
	properties := NewConnectionProperties()
	properties.SetClientConnectionName(connName)
	conn, err := DialConfig(amqpURL, Config{
		Recovery: &Recovery{
			ReconnectionConfig: &ReconnectionConfig{MaxRetryCount: 5, RetryInterval: time.Second},
			TopologyRecovery:   deleter,
		},
		Locale:     defaultLocale,
		Properties: properties,
	})
	if err != nil {
		t.Fatalf("DialConfig failed: %v", err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		t.Fatalf("Channel failed: %v", err)
	}
	deliveries := make([]<-chan Delivery, healthyN)
	for i := 0; i < healthyN; i++ {
		deliveries[i], err = ch.Consume(healthyQueue(i), fmt.Sprintf("%sa-%02d", prefix, i), true, false, false, false, nil)
		if err != nil {
			t.Fatalf("Consume %d failed: %v", i, err)
		}
	}
	if _, err := ch.Consume(badQueue, badTag, true, false, false, false, nil); err != nil {
		t.Fatalf("Consume %s failed: %v", badQueue, err)
	}

	states := make(chan *StateChanged, 16)
	conn.NotifyStateChange(states)
	dropConnection(t, connName)
	skipped := waitForRecoverySkipped(t, states)
	if deleter.err != nil {
		t.Fatalf("Deleting %s during recovery failed: %v", badQueue, deleter.err)
	}
	assertOnlyConsumerSkipped(t, skipped, badTag)

	for i := 0; i < healthyN; i++ {
		q, err := adminCh.QueueDeclarePassive(healthyQueue(i), true, false, false, false, nil)
		if err != nil {
			t.Fatalf("QueueDeclarePassive %s failed: %v", healthyQueue(i), err)
		}
		if q.Consumers != 1 {
			t.Errorf("Queue %s has %d consumers after recovery, want 1", q.Name, q.Consumers)
		}
		if err := adminCh.Publish("", healthyQueue(i), false, false, Publishing{Body: []byte("after")}); err != nil {
			t.Fatalf("Publish failed: %v", err)
		}
		select {
		case <-deliveries[i]:
		case <-time.After(5 * time.Second):
			t.Errorf("Consumer on %s received nothing after recovery", healthyQueue(i))
		}
	}
}

// TestConnectionRecoveryRestoresTopologyDeletedWithCancelledConsumers checks
// that when a failed re-subscription closes a channel, the auto-delete queues
// of the consumers it cancels, and the bindings and auto-delete exchanges the
// broker deletes with them, are redeclared before those consumers are
// re-subscribed. This includes a binding recorded on another channel and a
// server-named queue.
func TestConnectionRecoveryRestoresTopologyDeletedWithCancelledConsumers(t *testing.T) {
	const (
		connName = "test-recovery-restore-deleted"
		prefix   = "test-recovery-restore-deleted-"
		badQueue = prefix + "bad-q"
		// Consumers are re-subscribed in tag order, so this one fails last.
		badTag = prefix + "z-bad"
		key    = "k"
	)

	admin := integrationConnection(t, connName+"-admin")
	defer admin.Close()
	adminCh, err := admin.Channel()
	if err != nil {
		t.Fatalf("Admin channel failed: %v", err)
	}
	_, _ = adminCh.QueueDelete(badQueue, false, false, false)
	if _, err := adminCh.QueueDeclare(badQueue, true, false, false, false, nil); err != nil {
		t.Fatalf("QueueDeclare %s failed: %v", badQueue, err)
	}
	defer func() { _, _ = adminCh.QueueDelete(badQueue, false, false, false) }()

	deleter := &deleteBeforeTopologyRecovery{ch: adminCh, queue: badQueue}
	properties := NewConnectionProperties()
	properties.SetClientConnectionName(connName)
	conn, err := DialConfig(amqpURL, Config{
		Recovery: &Recovery{
			ReconnectionConfig: &ReconnectionConfig{MaxRetryCount: 5, RetryInterval: time.Second},
			TopologyRecovery:   deleter,
		},
		Locale:     defaultLocale,
		Properties: properties,
	})
	if err != nil {
		t.Fatalf("DialConfig failed: %v", err)
	}
	defer conn.Close()

	ch1, err := conn.Channel()
	if err != nil {
		t.Fatalf("Channel failed: %v", err)
	}
	ch2, err := conn.Channel()
	if err != nil {
		t.Fatalf("Channel failed: %v", err)
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatalf("Topology setup failed: %v", err)
		}
	}
	declareExchange := func(ch *Channel, name string) {
		t.Helper()
		must(ch.ExchangeDeclare(name, ExchangeDirect, false, true, false, false, nil))
	}

	type route struct {
		exchange   string
		deliveries <-chan Delivery
	}
	var routes []route
	for i := 0; i < 3; i++ {
		x, q := fmt.Sprintf("%sx-%d", prefix, i), fmt.Sprintf("%sq-%d", prefix, i)
		declareExchange(ch1, x)
		_, err := ch1.QueueDeclare(q, true, true, false, false, nil)
		must(err)
		must(ch1.QueueBind(q, key, x, false, nil))
		d, err := ch1.Consume(q, fmt.Sprintf("%sa-%d", prefix, i), true, false, false, false, nil)
		must(err)
		routes = append(routes, route{x, d})
	}

	// Deleting x-0 removes this exchange's only binding, so it is deleted too.
	declareExchange(ch1, prefix+"up")
	must(ch1.ExchangeBind(prefix+"x-0", key, prefix+"up", false, nil))
	routes = append(routes, route{prefix + "up", routes[0].deliveries})

	declareExchange(ch2, prefix+"x-other")
	must(ch2.QueueBind(prefix+"q-1", key, prefix+"x-other", false, nil))
	routes = append(routes, route{prefix + "x-other", routes[1].deliveries})

	declareExchange(ch1, prefix+"x-s")
	sq, err := ch1.QueueDeclare("", false, true, true, false, nil)
	must(err)
	must(ch1.QueueBind(sq.Name, key, prefix+"x-s", false, nil))
	sd, err := ch1.Consume(sq.Name, prefix+"a-s", true, false, false, false, nil)
	must(err)
	routes = append(routes, route{prefix + "x-s", sd})

	_, err = ch1.Consume(badQueue, badTag, true, false, false, false, nil)
	must(err)

	states := make(chan *StateChanged, 16)
	conn.NotifyStateChange(states)
	dropConnection(t, connName)
	skipped := waitForRecoverySkipped(t, states)
	if deleter.err != nil {
		t.Fatalf("Deleting %s during recovery failed: %v", badQueue, deleter.err)
	}
	assertOnlyConsumerSkipped(t, skipped, badTag)

	for _, r := range routes {
		pubCh, err := admin.Channel()
		if err != nil {
			t.Fatalf("Publisher channel failed: %v", err)
		}
		if err := pubCh.ExchangeDeclarePassive(r.exchange, ExchangeDirect, false, true, false, false, nil); err != nil {
			t.Errorf("Exchange %s is missing after recovery: %v", r.exchange, err)
			continue
		}
		if err := pubCh.Publish(r.exchange, key, false, false, Publishing{Body: []byte(r.exchange)}); err != nil {
			t.Fatalf("Publish to %s failed: %v", r.exchange, err)
		}
		select {
		case d, ok := <-r.deliveries:
			if !ok || string(d.Body) != r.exchange {
				t.Errorf("Expected the message published to %s, got %q (open: %t)", r.exchange, d.Body, ok)
			}
		case <-time.After(5 * time.Second):
			t.Errorf("Message published to %s was not delivered after recovery", r.exchange)
		}
		_ = pubCh.Close()
	}
}

// TestChannelRecoveryRestoresTopologyRecordedOnAnotherChannel checks that
// recovering a channel redeclares an auto-delete queue that another channel
// declared, after the channel's close cancelled the queue's only consumer and
// the broker deleted the queue.
func TestChannelRecoveryRestoresTopologyRecordedOnAnotherChannel(t *testing.T) {
	const (
		connName = "test-channel-recovery-other-channel"
		queue    = connName + "-q"
	)

	properties := NewConnectionProperties()
	properties.SetClientConnectionName(connName)
	conn, err := DialConfig(amqpURL, Config{
		Recovery: &Recovery{
			ReconnectionConfig: &ReconnectionConfig{MaxRetryCount: 5, RetryInterval: time.Second},
		},
		Locale:     defaultLocale,
		Properties: properties,
	})
	if err != nil {
		t.Fatalf("DialConfig failed: %v", err)
	}
	defer conn.Close()

	declaring, err := conn.Channel()
	if err != nil {
		t.Fatalf("Channel failed: %v", err)
	}
	consuming, err := conn.Channel()
	if err != nil {
		t.Fatalf("Channel failed: %v", err)
	}
	if _, err := declaring.QueueDeclare(queue, false, true, true, false, nil); err != nil {
		t.Fatalf("QueueDeclare failed: %v", err)
	}
	deliveries, err := consuming.Consume(queue, "", true, false, false, false, nil)
	if err != nil {
		t.Fatalf("Consume failed: %v", err)
	}

	states := make(chan *StateChanged, 16)
	consuming.NotifyStateChange(states)
	if _, err := consuming.QueueDeclarePassive(queue+"-missing", false, false, false, false, nil); err == nil {
		t.Fatal("Expected the passive declare of a missing queue to close the channel")
	}

	timeout := time.After(10 * time.Second)
	for recovered := false; !recovered; {
		select {
		case sc := <-states:
			t.Logf("Channel state changed: %s", sc)
			if sc.From == StateReconnecting && sc.To == StateOpen {
				if len(sc.SkippedTopologyEntities) != 0 {
					t.Fatalf("Expected no skipped entities, got %v", sc.SkippedTopologyEntities)
				}
				recovered = true
			}
		case <-timeout:
			t.Fatal("Timeout waiting for channel recovery")
		}
	}

	if err := declaring.Publish("", queue, false, false, Publishing{Body: []byte("after")}); err != nil {
		t.Fatalf("Publish failed: %v", err)
	}
	select {
	case d, ok := <-deliveries:
		if !ok || string(d.Body) != "after" {
			t.Fatalf("Expected the message published after recovery, got %q (open: %t)", d.Body, ok)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Consumer received nothing after channel recovery")
	}
}

// TestChannelRecoveryRedeclaresAutoDeleteExchange checks that a channel
// recovery restores an auto-delete exchange that the broker deleted with the
// channel's consumer. Right after the close, the broker can still report the
// exchange as existing, so each run has only a chance of catching a recovery
// that redeclares it too early.
func TestChannelRecoveryRedeclaresAutoDeleteExchange(t *testing.T) {
	const (
		connName = "test-channel-recovery-auto-delete-exchange"
		exchange = connName + "-x"
		queue    = connName + "-q"
		key      = "k"
		runs     = 50
	)

	admin := integrationConnection(t, connName+"-admin")
	defer admin.Close()

	properties := NewConnectionProperties()
	properties.SetClientConnectionName(connName)
	conn, err := DialConfig(amqpURL, Config{
		Recovery: &Recovery{
			ReconnectionConfig: &ReconnectionConfig{MaxRetryCount: 5, RetryInterval: time.Second},
		},
		Locale:     defaultLocale,
		Properties: properties,
	})
	if err != nil {
		t.Fatalf("DialConfig failed: %v", err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		t.Fatalf("Channel failed: %v", err)
	}
	if err := ch.ExchangeDeclare(exchange, ExchangeDirect, false, true, false, false, nil); err != nil {
		t.Fatalf("ExchangeDeclare failed: %v", err)
	}
	if _, err := ch.QueueDeclare(queue, true, true, false, false, nil); err != nil {
		t.Fatalf("QueueDeclare failed: %v", err)
	}
	if err := ch.QueueBind(queue, key, exchange, false, nil); err != nil {
		t.Fatalf("QueueBind failed: %v", err)
	}
	deliveries, err := ch.Consume(queue, "", true, false, false, false, nil)
	if err != nil {
		t.Fatalf("Consume failed: %v", err)
	}
	states := make(chan *StateChanged, 16)
	ch.NotifyStateChange(states)

	for run := 0; run < runs; run++ {
		if _, err := ch.QueueDeclarePassive(queue+"-missing", false, false, false, false, nil); err == nil {
			t.Fatal("Expected the passive declare of a missing queue to close the channel")
		}
		timeout := time.After(10 * time.Second)
		for recovered := false; !recovered; {
			select {
			case sc := <-states:
				if sc.From == StateReconnecting && sc.To == StateOpen {
					if len(sc.SkippedTopologyEntities) != 0 {
						t.Fatalf("Run %d: expected no skipped entities, got %v", run, sc.SkippedTopologyEntities)
					}
					recovered = true
				}
			case <-timeout:
				t.Fatalf("Run %d: timeout waiting for channel recovery", run)
			}
		}

		pubCh, err := admin.Channel()
		if err != nil {
			t.Fatalf("Publisher channel failed: %v", err)
		}
		if err := pubCh.Publish(exchange, key, false, false, Publishing{Body: []byte("after")}); err != nil {
			t.Fatalf("Publish failed: %v", err)
		}
		select {
		case <-deliveries:
		case <-time.After(5 * time.Second):
			t.Fatalf("Run %d: message published to %s was not delivered after recovery", run, exchange)
		}
		_ = pubCh.Close()
	}
}
