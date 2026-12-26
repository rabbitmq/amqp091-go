// Copyright (c) 2026 Broadcom, Inc. All Rights Reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package amqp091

import (
	"bytes"
	"strings"
	"testing"
)

func TestWriteShortstrTruncationReturnsError(t *testing.T) {
	longStr := strings.Repeat("a", 256) // 256 bytes > 255 max
	var buf bytes.Buffer
	err := writeShortstr(&buf, longStr)
	if err == nil {
		t.Fatal("expected error for shortstr > 255 bytes, got nil")
	}
}

func TestWriteShortstrExact255Succeeds(t *testing.T) {
	s := strings.Repeat("a", 255)
	var buf bytes.Buffer
	if err := writeShortstr(&buf, s); err != nil {
		t.Fatalf("unexpected error for 255-byte shortstr: %v", err)
	}
	if buf.Len() != 256 { // 1-byte length prefix + 255 bytes
		t.Fatalf("wrong output length: %d", buf.Len())
	}
}

func TestWriteTableRejectsExcessiveNesting(t *testing.T) {
	var buf bytes.Buffer
	if err := writeTable(&buf, nestedTable(maxFieldDepth+1)); err != nil {
		t.Errorf("table nested to the read-side limit should encode: %s", err)
	}
	if _, err := readTable(&buf); err != nil {
		t.Errorf("table nested to the limit should decode on the read side: %s", err)
	}

	buf.Reset()
	if err := writeTable(&buf, nestedTable(maxFieldDepth+2)); err == nil {
		t.Error("writeTable should fail for table nested beyond maxFieldDepth")
	}

	cyclic := Table{}
	cyclic["self"] = cyclic
	buf.Reset()
	if err := writeTable(&buf, cyclic); err == nil {
		t.Error("writeTable should fail for a cyclic table")
	}
}
