package amqp091

import (
	"fmt"
	"math"
	"testing"
	"time"
)

func TestNewError(t *testing.T) {
	testCases := []struct {
		code           uint16
		text           string
		expectedServer bool
		recoverable    bool
		temporary      bool
	}{
		// Just three basics samples
		{404, "Not Found", true, true, false},
		{500, "Internal Server Error", true, false, false},
		{403, "Forbidden", true, true, false},
		{311, "Content Too Large", true, true, true},
	}

	for _, tc := range testCases {
		aerr := newError(tc.code, tc.text)
		if aerr.Code != int(tc.code) {
			t.Errorf("expected Code %d, got %d", tc.code, aerr.Code)
		}
		if aerr.Reason != tc.text {
			t.Errorf("expected Reason %s, got %s", tc.text, aerr.Reason)
		}
		if aerr.Server != tc.expectedServer {
			t.Errorf("expected Server to be %v", tc.expectedServer)
		}
		if aerr.Recover != tc.recoverable {
			t.Errorf("expected Recover to be %v", tc.recoverable)
		}

		if ok := aerr.Recoverable(); ok != tc.recoverable {
			t.Errorf("expected err to be temporary %v", tc.recoverable)
		}

		if ok := aerr.Temporary(); ok != tc.temporary {
			t.Errorf("expected err to be retriable %v", tc.recoverable)
		}
	}
}

func TestErrorMessage(t *testing.T) {
	var err error = newError(404, "Not Found")

	expected := `Exception (404) Reason: "Not Found"`

	if got := err.Error(); expected != got {
		t.Errorf("expected Error %q, got %q", expected, got)
	}

	expected = `Exception=404, Reason="Not Found", Recover=true, Server=true`

	if got := fmt.Sprintf("%#v", err); expected != got {
		t.Errorf("expected go string %q, got %q", expected, got)
	}
}

func TestValidateField(t *testing.T) {
	// Test case for simple types
	simpleTypes := []any{
		nil, true, byte(1), int8(1), 10, int16(10), int32(10), int64(10),
		uint16(10), uint32(10),
		float32(1.0), float64(1.0), "string", []byte("byte slice"),
		Decimal{Scale: 2, Value: 12345},
		time.Now(),
	}
	for _, v := range simpleTypes {
		if err := validateField(v); err != nil {
			t.Errorf("validateField failed for simple type %T: %s", v, err)
		}
	}

	// Test case for []any
	sliceTypes := []any{
		"string", 10, uint16(10), uint32(10), float64(1.0), Decimal{Scale: 2, Value: 12345},
	}
	if err := validateField(sliceTypes); err != nil {
		t.Errorf("validateField failed for []any: %s", err)
	}

	// Test case for Table
	tableType := Table{
		"key1": "value1",
		"key2": 10,
		"key3": []any{"nested string", 20, uint16(30)},
		"key4": uint32(40),
	}
	if err := validateField(tableType); err != nil {
		t.Errorf("validateField failed for Table: %s", err)
	}

	if err := validateField(uint64(10)); err == nil {
		t.Error("validateField should fail for unsupported type uint64 but it didn't")
	}

	for _, v := range []int{math.MaxInt32, math.MinInt32} {
		if err := validateField(v); err != nil {
			t.Errorf("validateField failed for int %d: %s", v, err)
		}
	}

	// These values only fit in an int where int is 64 bits wide.
	for _, v := range []int64{math.MaxInt32 + 1, math.MinInt32 - 1} {
		if int64(int(v)) != v {
			continue
		}
		if err := validateField(int(v)); err == nil {
			t.Errorf("validateField should fail for int %d but it didn't", v)
		}
		if err := validateField(Table{"key": []any{int(v)}}); err == nil {
			t.Errorf("validateField should fail for nested int %d but it didn't", v)
		}
		if err := validateField(v); err != nil {
			t.Errorf("validateField failed for int64 %d: %s", v, err)
		}
	}

	// Test case for unsupported type
	unsupportedType := struct{}{}
	if err := validateField(unsupportedType); err == nil {
		t.Error("validateField should fail for unsupported type but it didn't")
	}
}

func nestedTable(levels int) Table {
	tbl := Table{"leaf": "x"}
	for i := 1; i < levels; i++ {
		tbl = Table{"n": tbl}
	}
	return tbl
}

func TestValidateRejectsExcessiveNesting(t *testing.T) {
	// The read side rejects tables/arrays nested deeper than maxFieldDepth;
	// validation must reject the same shapes instead of recursing forever
	// on cyclic or deeply nested values.
	if err := nestedTable(maxFieldDepth + 1).Validate(); err != nil {
		t.Errorf("table nested to the read-side limit should validate: %s", err)
	}
	if err := nestedTable(maxFieldDepth + 2).Validate(); err == nil {
		t.Error("validateField should fail for table nested beyond maxFieldDepth")
	}

	cyclic := Table{}
	cyclic["self"] = cyclic
	if err := cyclic.Validate(); err == nil {
		t.Error("validateField should fail for a cyclic table")
	}

	cyclicArray := make([]any, 1)
	cyclicArray[0] = cyclicArray
	if err := (Table{"a": cyclicArray}).Validate(); err == nil {
		t.Error("validateField should fail for a cyclic array")
	}
}
