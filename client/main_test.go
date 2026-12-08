package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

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
	if want := "data x2 [binary 68656c6c6f, binary 6578747261]"; two != want {
		t.Fatalf("two data sections = %q, want %q", two, want)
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

func TestFlattenFullMessage(t *testing.T) {
	for body, want := range map[string]string{
		"data":       `data x1 [binary 68656c6c6f]`,
		"amqp-value": `amqp-value string "hello"`,
	} {
		f := flatten(fullMessage(body))
		if f["body"] != want {
			t.Errorf("%s: body = %q, want %q", body, f["body"], want)
		}
		for k, v := range map[string]string{
			"header.durable":                             "boolean true",
			"header.priority":                            "ubyte 7",
			"header.ttl":                                 "milliseconds 600000",
			"delivery-annotations.x-opt-da-string":       `string "delivery annotation"`,
			"message-annotations.x-opt-delivery-time":    "timestamp 2026-01-02T03:04:05.678Z",
			"message-annotations.x-opt-ulong":            "ulong 9223372036854775808",
			"message-annotations.x-opt-binary":           "binary fffe",
			"properties.to":                              `string "/queues/somewhere"`,
			"properties.group-sequence":                  "uint 7",
			"application-properties.app-uuid":            "uuid 100f0e0d-0c0b-0a09-0807-060504030201",
			"application-properties.app-binary-non-utf8": "binary fffe",
			"footer.x-opt-footer":                        `string "footer"`,
		} {
			if f[k] != v {
				t.Errorf("%s: %s = %q, want %q", body, k, f[k], v)
			}
		}
	}
}

func TestKeysIncludesReceivedOnly(t *testing.T) {
	got := keys(map[string]string{"properties.to": "x"}, map[string]string{"message-annotations.x-exchange": "y", "header.durable": "z"})
	want := []string{"header.durable", "message-annotations.x-exchange", "properties.to"}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("keys = %v, want %v", got, want)
	}
}

func TestDescribe(t *testing.T) {
	for _, c := range []struct {
		v    any
		want string
	}{
		{[]byte{1, 2}, "binary 0102"},
		{"s", `string "s"`},
		{uint64(5), "ulong 5"},
		{int64(5), "long 5"},
		{int32(5), "int 5"},
		{time.Date(2026, 1, 2, 3, 4, 5, 678_000_000, time.UTC), "timestamp 2026-01-02T03:04:05.678Z"},
		{amqp.UUID{1}, "uuid 01000000-0000-0000-0000-000000000000"},
	} {
		if got := describe(c.v); got != c.want {
			t.Errorf("describe(%#v) = %q, want %q", c.v, got, c.want)
		}
	}
	if !strings.Contains(describe([]byte(strings.Repeat("a", longValue+1))), "binary (") {
		t.Error("long binary not summarised")
	}
}

func TestVariantRows(t *testing.T) {
	sent := map[string]string{"properties.message-id": "binary 01"}
	recv := []map[string]string{
		{"properties.message-id": "binary 01"},
		{"message-annotations.x-message-id": "binary 01"},
	}
	rows := variantRows(sent, recv, []string{"properties.message-id", "message-annotations.x-message-id", "properties.to"})
	if len(rows) != 2 {
		t.Fatalf("rows = %v, want 2 rows", rows)
	}
	if rows[0][3] != "**dropped**" || rows[1][3] != "added: binary 01" || rows[1][2] != "-" {
		t.Fatalf("rows = %v", rows)
	}
}

func TestHolders(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`[{"name":"q1","messages":1},{"name":"q2","messages":0},{"name":"federation: x","messages":2}]`))
	}))
	defer srv.Close()
	old := mgmtBase
	mgmtBase = func(string) string { return srv.URL }
	defer func() { mgmtBase = old }()

	if h, err := holders([]watch{{"n", "q1"}, {"n", "q2"}}); err != nil || h != "n `q1` (1)" {
		t.Errorf("named queues: %q, %v", h, err)
	}
	if h, err := holders([]watch{{"n", ""}}); err != nil || h != "n `federation: x` (2)" {
		t.Errorf("federation prefix: %q, %v", h, err)
	}
	if _, err := holders([]watch{{"n", "missing"}}); err == nil {
		t.Error("missing queue accepted")
	}
	if err := checkEmpty([]watch{{"n", "q2"}}); err != nil {
		t.Errorf("empty queue rejected: %v", err)
	}
	if err := checkEmpty([]watch{{"n", "q1"}}); err == nil {
		t.Error("non-empty queue accepted")
	}
	if err := checkEmpty([]watch{{"n", "missing"}}); err == nil {
		t.Error("missing queue accepted by checkEmpty")
	}
	if err := checkEmpty([]watch{{"n", "q2"}, {"n", "q1"}}); err == nil {
		t.Error("non-empty second watch accepted")
	}
	if err := checkEmpty([]watch{{"n", "q1"}, {"n", "q2"}}); err == nil {
		t.Error("non-empty first watch accepted")
	}
}

func TestCheckObserved(t *testing.T) {
	if checkObserved(2*time.Second, "(not observed)") == nil {
		t.Error("unobserved long hold accepted")
	}
	if checkObserved(2*time.Second, "n `q` (1)") != nil {
		t.Error("observed long hold rejected")
	}
	if checkObserved(10*time.Millisecond, "(not observed)") != nil {
		t.Error("fast delivery rejected")
	}
}

func TestMgmtGetStatus(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		w.Write([]byte(`{"error":"not_authorised"}`))
	}))
	defer srv.Close()
	old := mgmtBase
	mgmtBase = func(string) string { return srv.URL }
	defer func() { mgmtBase = old }()
	var v any
	if err := mgmtGet("n", "/api/x", &v); err == nil {
		t.Error("non-200 response accepted")
	}
}
