// Copyright (c) 2026 Broadcom, Inc. All Rights Reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package amqp091

import (
	"testing"
	"time"
)

// TestLifeCycleClosingIsFinal checks that once a connection or channel starts
// closing, nothing moves it back to StateOpen or StateReconnecting.
func TestLifeCycleClosingIsFinal(t *testing.T) {
	type transition struct{ from, to LifeCycleState }
	tests := []struct {
		name string
		path []LifeCycleState
		want []transition
	}{
		{
			name: "closing",
			path: []LifeCycleState{StateClosing},
			want: []transition{{StateOpen, StateClosing}, {StateClosing, StateClosed}},
		},
		{
			name: "closed",
			path: []LifeCycleState{StateClosed},
			want: []transition{{StateOpen, StateClosed}},
		},
		{
			name: "closing during recovery",
			path: []LifeCycleState{StateReconnecting, StateClosing},
			want: []transition{{StateOpen, StateReconnecting}, {StateReconnecting, StateClosing}, {StateClosing, StateClosed}},
		},
		{
			name: "closed during recovery",
			path: []LifeCycleState{StateReconnecting, StateClosed},
			want: []transition{{StateOpen, StateReconnecting}, {StateReconnecting, StateClosed}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			l := newLifeCycle()
			l.SetState(StateOpen, nil)
			states := make(chan *StateChanged, 10)
			l.notifyStateChange(states)

			for _, s := range tt.path {
				if s == StateReconnecting {
					if !l.setStateReconnecting() {
						t.Fatal("setStateReconnecting() refused an open lifecycle")
					}
					continue
				}
				l.SetState(s, nil)
			}

			if l.setStateReconnecting() {
				t.Fatal("setStateReconnecting() accepted a closing lifecycle")
			}
			l.setStateOpen(nil)
			l.SetState(StateOpen, nil)
			l.SetState(StateReconnecting, nil)
			l.SetState(StateClosing, nil)
			l.SetState(StateClosed, nil)
			l.SetState(StateOpen, nil)
			l.setStateOpen(nil)
			if l.setStateReconnecting() {
				t.Fatal("setStateReconnecting() accepted a closed lifecycle")
			}

			var got []transition
			timeout := time.After(5 * time.Second)
			for done := false; !done; {
				select {
				case sc, ok := <-states:
					if !ok {
						done = true
						break
					}
					got = append(got, transition{sc.From, sc.To})
				case <-timeout:
					t.Fatalf("listener was not closed; transitions so far: %v", got)
				}
			}
			if len(got) != len(tt.want) {
				t.Fatalf("expected transitions %v, got %v", tt.want, got)
			}
			for i := range got {
				if got[i] != tt.want[i] {
					t.Fatalf("expected transitions %v, got %v", tt.want, got)
				}
			}
			if state := l.State(); state != StateClosed {
				t.Fatalf("expected StateClosed, got %v", state)
			}
		})
	}
}
