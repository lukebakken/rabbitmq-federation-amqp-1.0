package main

import (
	"strings"
	"testing"

	amqp "github.com/Azure/go-amqp"
)

func TestUntag(t *testing.T) {
	m := &amqp.Message{}
	n := tag(m)
	if err := untag(m, n); err != nil || m.ApplicationProperties != nil {
		t.Fatalf("matching nonce: err=%v props=%v", err, m.ApplicationProperties)
	}
	m2 := &amqp.Message{}
	n2 := tag(m2)
	if err := untag(m2, n2+1); err == nil {
		t.Fatal("mismatched nonce accepted")
	}
	if err := untag(&amqp.Message{}, 1); err == nil {
		t.Fatal("missing nonce accepted")
	}
}

func TestCell(t *testing.T) {
	cases := []struct {
		sent   string
		inSent bool
		recv   map[string]string
		want   string
	}{
		{"a", true, map[string]string{}, "**dropped**"},
		{"a", true, map[string]string{"k": "a"}, "same"},
		{"a", true, map[string]string{"k": "b"}, "**changed:** b"},
		{"", false, map[string]string{"k": "b"}, "added: b"},
		{"", false, map[string]string{}, "-"},
	}
	for _, c := range cases {
		if got := cell(c.sent, c.inSent, c.recv, "k"); got != c.want {
			t.Errorf("cell(%q, %v, %v) = %q, want %q", c.sent, c.inSent, c.recv, got, c.want)
		}
	}
}

func TestFlattenDataSections(t *testing.T) {
	one := flatten(&amqp.Message{Data: [][]byte{[]byte("hello")}})["body"]
	two := flatten(&amqp.Message{Data: [][]byte{[]byte("hello"), []byte("extra")}})["body"]
	if one == two {
		t.Fatalf("one and two data sections flatten the same: %q", one)
	}
}

func TestFlattenHeaderDefaultsAbsent(t *testing.T) {
	f := flatten(&amqp.Message{Header: &amqp.MessageHeader{Priority: 4}})
	for k := range f {
		t.Errorf("default header value flattened as present: %s = %s", k, f[k])
	}
	f = flatten(&amqp.Message{Header: &amqp.MessageHeader{Priority: 7}})
	if f["header.priority"] != "ubyte 7" {
		t.Errorf("header.priority = %q, want ubyte 7", f["header.priority"])
	}
}

func TestDescribeLongValues(t *testing.T) {
	a, b := strings.Repeat("a", 5000), strings.Repeat("a", 4999)+"b"
	if describe(a) == describe(b) {
		t.Fatal("different long strings describe the same")
	}
	if describe(a) == describe([]byte(a)) {
		t.Fatal("long string and long binary describe the same")
	}
}
