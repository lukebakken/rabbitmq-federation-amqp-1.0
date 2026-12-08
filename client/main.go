// Command client publishes AMQP 1.0 messages to one RabbitMQ node,
// consumes them over AMQP 1.0 from the same or a federated node, and
// reports how each message section survived the trip.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"math/rand/v2"
	"net/http"
	"os"
	"sort"
	"strings"
	"time"

	amqp "github.com/Azure/go-amqp"
)

const (
	upstream   = "rmq-upstream"
	downstream = "rmq-downstream"
	user       = "guest"
	pass       = "guest"
)

// path is one publish/consume route through the brokers.
type path struct {
	name    string
	pubHost string
	pubAddr string
	subHost string
	subAddr string
	// queues to report depth for while a delayed message is in flight
	watch []watch
}

type watch struct {
	host  string
	queue string // empty: every queue on host whose name starts with "federation:"
}

var fieldPaths = []path{
	{name: "baseline", pubHost: upstream, pubAddr: "/queues/baseline", subHost: upstream, subAddr: "/queues/baseline"},
	{name: "exchange federation", pubHost: upstream, pubAddr: "/exchanges/fed.direct/k", subHost: downstream, subAddr: "/queues/fed.x.q"},
	{name: "queue federation", pubHost: upstream, pubAddr: "/queues/fed.q", subHost: downstream, subAddr: "/queues/fed.q"},
}

var delayPaths = []path{
	{name: "baseline", pubHost: upstream, pubAddr: "/queues/baseline.dt", subHost: upstream, subAddr: "/queues/baseline.dt",
		watch: []watch{{upstream, "baseline.dt"}}},
	{name: "exchange federation", pubHost: upstream, pubAddr: "/exchanges/fed.direct/dt", subHost: downstream, subAddr: "/queues/fed.x.dt",
		watch: []watch{{upstream, ""}, {downstream, "fed.x.dt"}}},
	{name: "queue federation", pubHost: upstream, pubAddr: "/queues/fed.dt", subHost: downstream, subAddr: "/queues/fed.dt",
		watch: []watch{{upstream, "fed.dt"}, {downstream, "fed.dt"}}},
}

// fixedTime is a past instant with non-zero milliseconds, so truncation
// to whole seconds is visible and output is identical between runs.
var fixedTime = time.Date(2026, 1, 2, 3, 4, 5, 678_000_000, time.UTC)

const receiveTimeout = 30 * time.Second

func main() {
	ctx := context.Background()
	conns := map[string]*amqp.Session{}
	for _, h := range []string{upstream, downstream} {
		s, err := session(ctx, h)
		if err != nil {
			fatal("connect %s: %v", h, err)
		}
		conns[h] = s
	}

	fmt.Println("# AMQP 1.0 through RabbitMQ federation")
	fmt.Println()
	fmt.Printf("Broker version: upstream %s, downstream %s\n", brokerVersion(upstream), brokerVersion(downstream))
	fmt.Println()
	fmt.Println("In the field and variant tables, each path column compares what the consumer received with what was sent:")
	fmt.Println()
	fmt.Println("- `same`: received with the same type and value.")
	fmt.Println("- `changed: <value>`: received with a different type or value, shown.")
	fmt.Println("- `dropped`: sent but not received.")
	fmt.Println("- `added: <value>`: not sent, but received, shown; the broker or the federation link added it.")
	fmt.Println("- `-`: neither sent nor received on that path. In the `sent` column, `-` means the publisher did not set the field.")
	fmt.Println()

	for _, body := range []string{"data", "amqp-value"} {
		fieldTable(ctx, conns, body)
	}
	variantTable(ctx, conns)
	delayTable(ctx, conns)
}

func session(ctx context.Context, host string) (*amqp.Session, error) {
	var lastErr error
	for i := 0; i < 30; i++ {
		c, err := amqp.Dial(ctx, "amqp://"+host+":5672", &amqp.ConnOptions{
			SASLType:    amqp.SASLTypePlain(user, pass),
			HostName:    "vhost:/",
			ContainerID: "federation-demo-client",
		})
		if err == nil {
			return c.NewSession(ctx, nil)
		}
		lastErr = err
		time.Sleep(time.Second)
	}
	return nil, lastErr
}

// roundTrip attaches the receiver first, so that queue federation is
// already pulling when the message is published, then publishes msg and
// waits for one delivery.
func roundTrip(ctx context.Context, conns map[string]*amqp.Session, p path, msg *amqp.Message) (*amqp.Message, error) {
	r, err := conns[p.subHost].NewReceiver(ctx, p.subAddr, &amqp.ReceiverOptions{Credit: 1})
	if err != nil {
		return nil, fmt.Errorf("attach receiver %s: %w", p.subAddr, err)
	}
	defer r.Close(ctx)
	time.Sleep(time.Second)
	nonce := tag(msg)
	if err := send(ctx, conns[p.pubHost], p.pubAddr, msg); err != nil {
		return nil, err
	}
	rctx, cancel := context.WithTimeout(ctx, receiveTimeout)
	defer cancel()
	got, err := r.Receive(rctx, nil)
	if err != nil {
		return nil, fmt.Errorf("receive %s: %w", p.subAddr, err)
	}
	if err := r.AcceptMessage(ctx, got); err != nil {
		return nil, err
	}
	return got, untag(got, nonce)
}

// nonceKey marks each published message so that the consumer can prove it
// received that message and not one left over from an earlier round trip.
// It is removed before comparison, so it never appears in the results.
const nonceKey = "test-nonce"

// nonceSeq starts at a per-process random value, so that a message left
// in a queue by an earlier run cannot match.
var nonceSeq = rand.Int64N(1 << 62)

func tag(m *amqp.Message) int64 {
	nonceSeq++
	if m.ApplicationProperties == nil {
		m.ApplicationProperties = map[string]any{}
	}
	m.ApplicationProperties[nonceKey] = nonceSeq
	return nonceSeq
}

func untag(m *amqp.Message, want int64) error {
	got, ok := m.ApplicationProperties[nonceKey]
	if !ok || got != want {
		return fmt.Errorf("received a different message: %s = %v, want %d", nonceKey, got, want)
	}
	delete(m.ApplicationProperties, nonceKey)
	if len(m.ApplicationProperties) == 0 {
		m.ApplicationProperties = nil
	}
	return nil
}

func send(ctx context.Context, s *amqp.Session, addr string, msg *amqp.Message) error {
	snd, err := s.NewSender(ctx, addr, nil)
	if err != nil {
		return fmt.Errorf("attach sender %s: %w", addr, err)
	}
	defer snd.Close(ctx)
	if err := snd.Send(ctx, msg, nil); err != nil {
		return fmt.Errorf("send %s: %w", addr, err)
	}
	return nil
}

func ptr[T any](v T) *T { return &v }

// fullMessage sets every section and every property.
func fullMessage(body string) *amqp.Message {
	m := &amqp.Message{
		Header: &amqp.MessageHeader{Durable: true, Priority: 7, TTL: 10 * time.Minute},
		DeliveryAnnotations: amqp.Annotations{
			amqp.Symbol("x-opt-da-string"): "delivery annotation",
		},
		Annotations: amqp.Annotations{
			amqp.Symbol("x-opt-delivery-time"): fixedTime,
			amqp.Symbol("x-opt-string"):        "annotation",
			amqp.Symbol("x-opt-int"):           int32(-42),
			amqp.Symbol("x-opt-long"):          int64(1) << 40,
			amqp.Symbol("x-opt-ulong"):         uint64(1) << 63,
			amqp.Symbol("x-opt-bool"):          true,
			amqp.Symbol("x-opt-double"):        3.25,
			amqp.Symbol("x-opt-timestamp"):     fixedTime,
			amqp.Symbol("x-opt-binary"):        []byte{0xff, 0xfe},
			amqp.Symbol("x-opt-binary-utf8"):   []byte{0x09, 0x08},
			amqp.Symbol("x-opt-uuid"):          amqp.UUID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
		},
		Properties: &amqp.MessageProperties{
			MessageID:          "message-id-1",
			UserID:             []byte(user),
			To:                 ptr("/queues/somewhere"),
			Subject:            ptr("a subject"),
			ReplyTo:            ptr("/queues/replies"),
			CorrelationID:      "correlation-id-1",
			ContentType:        ptr("text/plain"),
			AbsoluteExpiryTime: ptr(time.Date(2099, 1, 2, 3, 4, 5, 678_000_000, time.UTC)),
			CreationTime:       ptr(fixedTime),
			GroupID:            ptr("group-1"),
			GroupSequence:      ptr(uint32(7)),
			ReplyToGroupID:     ptr("reply-group-1"),
		},
		ApplicationProperties: map[string]any{
			"app-string":          "value",
			"app-string-5000":     strings.Repeat("a", 5000),
			"app-int":             int32(-42),
			"app-long":            int64(1) << 40,
			"app-ulong":           uint64(1) << 63,
			"app-bool":            true,
			"app-double":          3.25,
			"app-timestamp":       fixedTime,
			"app-binary-utf8":     []byte{0x09, 0x08},
			"app-binary-non-utf8": []byte{0xff, 0xfe},
			"app-uuid":            amqp.UUID{16, 15, 14, 13, 12, 11, 10, 9, 8, 7, 6, 5, 4, 3, 2, 1},
		},
		Footer: amqp.Annotations{
			amqp.Symbol("x-opt-footer"): "footer",
		},
	}
	switch body {
	case "data":
		// content-encoding is only valid with a data body.
		m.Properties.ContentEncoding = ptr("x-demo-encoding")
		m.Data = [][]byte{[]byte("hello")}
	case "amqp-value":
		m.Properties.ContentType = nil
		m.Value = "hello"
	}
	return m
}

func fieldTable(ctx context.Context, conns map[string]*amqp.Session, body string) {
	sent := flatten(fullMessage(body))
	recv := make([]map[string]string, len(fieldPaths))
	for i, p := range fieldPaths {
		got, err := roundTrip(ctx, conns, p, fullMessage(body))
		if err != nil {
			fatal("%s (%s body): %v", p.name, body, err)
		}
		recv[i] = flatten(got)
	}

	fmt.Printf("## Fields, %s body\n\n", body)
	hdr := []string{"field", "sent"}
	for _, p := range fieldPaths {
		hdr = append(hdr, p.name)
	}
	var rows [][]string
	for _, k := range keys(append([]map[string]string{sent}, recv...)...) {
		s, inSent := sent[k]
		row := []string{k, "-"}
		if inSent {
			row[1] = s
		}
		for _, r := range recv {
			row = append(row, cell(s, inSent, r, k))
		}
		rows = append(rows, row)
	}
	table(hdr, rows)
}

func cell(sent string, inSent bool, recv map[string]string, k string) string {
	r, inRecv := recv[k]
	switch {
	case inSent && !inRecv:
		return "**dropped**"
	case inSent && r == sent:
		return "same"
	case inSent:
		return "**changed:** " + r
	case inRecv:
		return "added: " + r
	}
	return "-"
}

// variant is a small message testing one shape of a field, because the
// conversion treats some values differently by type or size.
type variant struct {
	name   string
	msg    func() *amqp.Message
	fields []string // rows to show; a row appears only if some message has the field
}

func idVariant(name string, v any) variant {
	return variant{
		name: "id " + name,
		msg: func() *amqp.Message {
			return &amqp.Message{
				Properties: &amqp.MessageProperties{MessageID: v, CorrelationID: v},
				Data:       [][]byte{[]byte("variant")},
			}
		},
		// The 0.9.1 conversion moves some id shapes into x- headers, which
		// come back as message annotations.
		fields: []string{"properties.message-id", "properties.correlation-id",
			"message-annotations.x-message-id", "message-annotations.x-correlation-id"},
	}
}

func propsVariant(name string, p amqp.MessageProperties, fields ...string) variant {
	return variant{
		name: name,
		msg: func() *amqp.Message {
			pp := p
			return &amqp.Message{Properties: &pp, Data: [][]byte{[]byte("variant")}}
		},
		fields: fields,
	}
}

var long300 = strings.Repeat("s", 300)

func annotationVariant(name string, key string, v any) variant {
	return variant{
		name: name,
		msg: func() *amqp.Message {
			return &amqp.Message{Annotations: amqp.Annotations{amqp.Symbol(key): v}, Data: [][]byte{[]byte("variant")}}
		},
		fields: []string{"message-annotations." + key},
	}
}

func appPropVariant(name string, key string, v any) variant {
	return variant{
		name: name,
		msg: func() *amqp.Message {
			return &amqp.Message{ApplicationProperties: map[string]any{key: v}, Data: [][]byte{[]byte("variant")}}
		},
		fields: []string{"application-properties." + key},
	}
}

var variants = []variant{
	idVariant("string", "id-1"),
	idVariant("uuid", amqp.UUID{0xa, 0xb, 0xc, 0xd, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12}),
	idVariant("ulong", uint64(99)),
	idVariant("binary", []byte{0xde, 0xad, 0xbe, 0xef}),
	idVariant("string, 300 bytes", long300),
	idVariant("string, urn:uuid", "urn:uuid:0a0b0c0d-0102-0304-0506-0708090a0b0c"),
	propsVariant("reply-to, not a queue address", amqp.MessageProperties{ReplyTo: ptr("/exchanges/amq.direct/replies")}, "properties.reply-to"),
	propsVariant("reply-to, 300 bytes", amqp.MessageProperties{ReplyTo: ptr("/queues/" + long300)}, "properties.reply-to"),
	propsVariant("reply-to, percent-encoded", amqp.MessageProperties{ReplyTo: ptr("/queues/a%7Eb")}, "properties.reply-to"),
	propsVariant("reply-to, invalid percent-encoding", amqp.MessageProperties{ReplyTo: ptr("/queues/a%zz")}, "properties.reply-to"),
	propsVariant("group-id, 300 bytes", amqp.MessageProperties{GroupID: ptr(long300)}, "properties.group-id"),
	propsVariant("content-type, 300 bytes", amqp.MessageProperties{ContentType: ptr(long300)}, "properties.content-type"),
	{
		name: "two data sections",
		msg: func() *amqp.Message {
			return &amqp.Message{Data: [][]byte{[]byte("hello"), []byte("extra")}}
		},
		fields: []string{"body"},
	},
	appPropVariant("application property key, 300 bytes", "k"+long300, "v"),
	appPropVariant("application property string with NUL", "app-nul", "a\x00b"),
	annotationVariant("annotation string with NUL", "x-opt-nul", "a\x00b"),
	annotationVariant("annotation string, 5000 bytes", "x-opt-string-5000", strings.Repeat("a", 5000)),
	annotationVariant("annotation key, 300 bytes", "x-opt-"+long300, "v"),
	annotationVariant("annotation key x-basic-*", "x-basic-custom", "v"),
}

func variantTable(ctx context.Context, conns map[string]*amqp.Session) {
	fmt.Println("## Variants")
	fmt.Println()
	fmt.Println("Each variant is a separate small message that tests one shape of a field.")
	fmt.Println()
	hdr := []string{"variant", "field", "sent"}
	for _, p := range fieldPaths {
		hdr = append(hdr, p.name)
	}
	var rows [][]string
	for _, v := range variants {
		sent := flatten(v.msg())
		recv := make([]map[string]string, len(fieldPaths))
		for i, p := range fieldPaths {
			got, err := roundTrip(ctx, conns, p, v.msg())
			if err != nil {
				fatal("%s (%s): %v", p.name, v.name, err)
			}
			recv[i] = flatten(got)
		}
		for _, r := range variantRows(sent, recv, v.fields) {
			rows = append(rows, append([]string{v.name}, r...))
		}
	}
	table(hdr, rows)
}

// variantRows returns a row for each field present in the sent message or
// in any received message.
func variantRows(sent map[string]string, recv []map[string]string, fields []string) [][]string {
	var rows [][]string
	for _, f := range fields {
		s, inSent := sent[f]
		seen := inSent
		row := []string{shortKey(f), "-"}
		if inSent {
			row[1] = s
		}
		for _, r := range recv {
			_, ok := r[f]
			seen = seen || ok
			row = append(row, cell(s, inSent, r, f))
		}
		if seen {
			rows = append(rows, row)
		}
	}
	return rows
}

// shortKey abbreviates long field names so that table rows stay readable.
func shortKey(k string) string {
	if len(k) > longValue {
		return fmt.Sprintf("%s... (%d bytes)", k[:40], len(k))
	}
	return k
}

func delayTable(ctx context.Context, conns map[string]*amqp.Session) {
	const delay = 5 * time.Second
	fmt.Println("## x-opt-delivery-time")
	fmt.Println()
	fmt.Printf("Each message carries `x-opt-delivery-time = publish time + %s`. ", delay)
	fmt.Printf("\"first delivery\" is the time from publish to delivery. ")
	fmt.Printf("\"after modified\" is the time from settling the first delivery with a `modified` outcome, ")
	fmt.Printf("whose annotations set `x-opt-delivery-time = settle time + %s`, to redelivery. ", delay)
	fmt.Println("\"held by\" is the first queue the management API reported holding the message, polled every 250 ms; \"(not observed)\" means no poll saw it in a watched queue before it was delivered.")
	fmt.Println()
	hdr := []string{"path", "encoding", "first delivery", "held by", "after modified"}
	var rows [][]string
	for _, enc := range []string{"timestamp", "long"} {
		for _, p := range delayPaths {
			first, held, again, err := delayRun(ctx, conns, p, enc, delay)
			if err != nil {
				fatal("%s (%s): %v", p.name, enc, err)
			}
			rows = append(rows, []string{p.name, enc, secs(first), held, secs(again)})
		}
	}
	table(hdr, rows)
}

func deliveryTime(t time.Time, enc string) any {
	if enc == "long" {
		return t.UnixMilli()
	}
	return t
}

func delayRun(ctx context.Context, conns map[string]*amqp.Session, p path, enc string, delay time.Duration) (time.Duration, string, time.Duration, error) {
	r, err := conns[p.subHost].NewReceiver(ctx, p.subAddr, &amqp.ReceiverOptions{Credit: 1})
	if err != nil {
		return 0, "", 0, err
	}
	defer r.Close(ctx)
	time.Sleep(time.Second)

	msg := &amqp.Message{
		Header: &amqp.MessageHeader{Durable: true},
		Data:   [][]byte{[]byte("delay test")},
	}
	if err := checkEmpty(p.watch); err != nil {
		return 0, "", 0, err
	}
	nonce := tag(msg)
	start := time.Now()
	msg.Annotations = amqp.Annotations{amqp.Symbol("x-opt-delivery-time"): deliveryTime(start.Add(delay), enc)}
	if err := send(ctx, conns[p.pubHost], p.pubAddr, msg); err != nil {
		return 0, "", 0, err
	}

	type result struct {
		m   *amqp.Message
		at  time.Time
		err error
	}
	ch := make(chan result, 1)
	go func() {
		rctx, cancel := context.WithTimeout(ctx, receiveTimeout)
		defer cancel()
		m, err := r.Receive(rctx, nil)
		ch <- result{m, time.Now(), err}
	}()

	// Poll until a watched queue reports the message or it is delivered.
	held := "(not observed)"
	var res result
	poll := time.NewTicker(250 * time.Millisecond)
	defer poll.Stop()
wait:
	for {
		select {
		case res = <-ch:
			break wait
		case <-poll.C:
			if held[0] != '(' {
				continue
			}
			h, err := holders(p.watch)
			if err != nil {
				return 0, "", 0, err
			}
			if h != "" {
				held = h
			}
		}
	}
	if res.err != nil {
		return 0, "", 0, res.err
	}
	first := res.at.Sub(start)
	if err := untag(res.m, nonce); err != nil {
		return 0, "", 0, err
	}
	if err := checkObserved(first, held); err != nil {
		return 0, "", 0, err
	}

	settle := time.Now()
	err = r.ModifyMessage(ctx, res.m, &amqp.ModifyMessageOptions{
		Annotations: amqp.Annotations{amqp.Symbol("x-opt-delivery-time"): deliveryTime(settle.Add(delay), enc)},
	})
	if err != nil {
		return 0, "", 0, err
	}
	rctx, cancel := context.WithTimeout(ctx, receiveTimeout)
	defer cancel()
	m2, err := r.Receive(rctx, nil)
	if err != nil {
		return 0, "", 0, err
	}
	again := time.Since(settle)
	if err := untag(m2, nonce); err != nil {
		return 0, "", 0, err
	}
	return first, held, again, r.AcceptMessage(ctx, m2)
}

// checkEmpty fails unless every watched queue exists and is empty. It runs
// before publishing, so that a missing queue is caught even when delivery
// is too fast to poll, and a leftover count is not reported as the holder.
func checkEmpty(ws []watch) error {
	h, err := holders(ws)
	if err != nil {
		return err
	}
	if h != "" {
		return fmt.Errorf("watched queues not empty before publishing: %s", h)
	}
	return nil
}

// checkObserved fails when a message was held for over a second without
// any watched queue reporting it: the detector is then not working, and
// its column would mislead.
func checkObserved(first time.Duration, held string) error {
	if first > time.Second && strings.HasPrefix(held, "(") {
		return fmt.Errorf("message held for %s but no watched queue reported it", secs(first))
	}
	return nil
}

func secs(d time.Duration) string { return fmt.Sprintf("%.3f s", d.Seconds()) }

var httpClient = &http.Client{Timeout: 5 * time.Second}

// mgmtBase is a variable so that tests can point it at a fake server.
var mgmtBase = func(host string) string { return "http://" + host + ":15672" }

type mgmtQueue struct {
	Name     string `json:"name"`
	Messages int    `json:"messages"`
}

func mgmtGet(host, path string, v any) error {
	req, err := http.NewRequest("GET", mgmtBase(host)+path, nil)
	if err != nil {
		return err
	}
	req.SetBasicAuth(user, pass)
	resp, err := httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("GET %s%s: %s", host, path, resp.Status)
	}
	return json.NewDecoder(resp.Body).Decode(v)
}

// holders lists watched queues reporting at least one message.
func holders(ws []watch) (string, error) {
	var out []string
	for _, w := range ws {
		var qs []mgmtQueue
		// disable_stats and enable_queue_totals make the broker read message
		// counts from the queues instead of from the statistics database,
		// which can lag by seconds.
		if err := mgmtGet(w.host, "/api/queues/%2F?disable_stats=true&enable_queue_totals=true", &qs); err != nil {
			return "", err
		}
		found := false
		for _, q := range qs {
			match := q.Name == w.queue || (w.queue == "" && strings.HasPrefix(q.Name, "federation:"))
			found = found || match
			if match && q.Messages > 0 {
				out = append(out, fmt.Sprintf("%s `%s` (%d)", w.host, q.Name, q.Messages))
			}
		}
		// An absent queue would otherwise read as an empty one.
		if !found {
			return "", fmt.Errorf("no queue matching %q on %s", w.queue, w.host)
		}
	}
	return strings.Join(out, ", "), nil
}

func brokerVersion(host string) string {
	var o struct {
		RabbitMQVersion string `json:"rabbitmq_version"`
	}
	if err := mgmtGet(host, "/api/overview", &o); err != nil {
		fatal("broker version of %s: %v", host, err)
	}
	return o.RabbitMQVersion
}

// flatten maps every field present in msg to "type value".
func flatten(m *amqp.Message) map[string]string {
	f := map[string]string{}
	// go-amqp leaves default header values off the wire when sending, and
	// decodes an absent field as its Go zero value, so a field at its
	// default is treated as absent on both sides.
	if h := m.Header; h != nil {
		if h.Durable {
			f["header.durable"] = describe(h.Durable)
		}
		if h.Priority != 4 {
			f["header.priority"] = describe(h.Priority)
		}
		if h.TTL != 0 {
			f["header.ttl"] = fmt.Sprintf("milliseconds %d", h.TTL.Milliseconds())
		}
		if h.FirstAcquirer {
			f["header.first-acquirer"] = describe(h.FirstAcquirer)
		}
		if h.DeliveryCount != 0 {
			f["header.delivery-count"] = describe(h.DeliveryCount)
		}
	}
	for k, v := range m.DeliveryAnnotations {
		f["delivery-annotations."+fmt.Sprint(k)] = describe(v)
	}
	for k, v := range m.Annotations {
		f["message-annotations."+fmt.Sprint(k)] = describe(v)
	}
	if p := m.Properties; p != nil {
		add := func(name string, present bool, v any) {
			if present {
				f["properties."+name] = describe(v)
			}
		}
		add("message-id", p.MessageID != nil, p.MessageID)
		add("user-id", p.UserID != nil, p.UserID)
		add("to", p.To != nil, deref(p.To))
		add("subject", p.Subject != nil, deref(p.Subject))
		add("reply-to", p.ReplyTo != nil, deref(p.ReplyTo))
		add("correlation-id", p.CorrelationID != nil, p.CorrelationID)
		add("content-type", p.ContentType != nil, deref(p.ContentType))
		add("content-encoding", p.ContentEncoding != nil, deref(p.ContentEncoding))
		add("absolute-expiry-time", p.AbsoluteExpiryTime != nil, deref(p.AbsoluteExpiryTime))
		add("creation-time", p.CreationTime != nil, deref(p.CreationTime))
		add("group-id", p.GroupID != nil, deref(p.GroupID))
		add("group-sequence", p.GroupSequence != nil, deref(p.GroupSequence))
		add("reply-to-group-id", p.ReplyToGroupID != nil, deref(p.ReplyToGroupID))
	}
	for k, v := range m.ApplicationProperties {
		f["application-properties."+k] = describe(v)
	}
	switch {
	case m.Data != nil:
		var parts []string
		for _, d := range m.Data {
			parts = append(parts, describe(d))
		}
		f["body"] = fmt.Sprintf("data x%d [%s]", len(m.Data), strings.Join(parts, ", "))
	case m.Value != nil:
		f["body"] = "amqp-value " + describe(m.Value)
	case m.Sequence != nil:
		f["body"] = fmt.Sprintf("amqp-sequence %v", m.Sequence)
	}
	for k, v := range m.Footer {
		f["footer."+fmt.Sprint(k)] = describe(v)
	}
	return f
}

func deref[T any](p *T) any {
	if p == nil {
		return nil
	}
	return *p
}

func describe(v any) string {
	switch t := v.(type) {
	case nil:
		return "null"
	case string:
		if len(t) > longValue {
			return fmt.Sprintf("string (%d bytes, fnv-1a %016x)", len(t), fnv64(t))
		}
		return fmt.Sprintf("string %q", t)
	case amqp.Symbol:
		return fmt.Sprintf("symbol %s", string(t))
	case bool:
		return fmt.Sprintf("boolean %t", t)
	case uint8:
		return fmt.Sprintf("ubyte %d", t)
	case uint16:
		return fmt.Sprintf("ushort %d", t)
	case uint32:
		return fmt.Sprintf("uint %d", t)
	case uint64:
		return fmt.Sprintf("ulong %d", t)
	case int8:
		return fmt.Sprintf("byte %d", t)
	case int16:
		return fmt.Sprintf("short %d", t)
	case int32:
		return fmt.Sprintf("int %d", t)
	case int64:
		return fmt.Sprintf("long %d", t)
	case float32:
		return fmt.Sprintf("float %g", t)
	case float64:
		return fmt.Sprintf("double %g", t)
	case time.Time:
		return "timestamp " + t.UTC().Format("2006-01-02T15:04:05.000Z")
	case []byte:
		if len(t) > longValue {
			return fmt.Sprintf("binary (%d bytes, fnv-1a %016x)", len(t), fnv64(string(t)))
		}
		return fmt.Sprintf("binary %x", t)
	case amqp.UUID:
		return "uuid " + t.String()
	case []any:
		var parts []string
		for _, e := range t {
			parts = append(parts, describe(e))
		}
		return "list [" + strings.Join(parts, ", ") + "]"
	case map[any]any:
		var parts []string
		for k, e := range t {
			parts = append(parts, fmt.Sprint(k)+": "+describe(e))
		}
		sort.Strings(parts)
		return "map {" + strings.Join(parts, ", ") + "}"
	case map[string]any:
		var parts []string
		for k, e := range t {
			parts = append(parts, k+": "+describe(e))
		}
		sort.Strings(parts)
		return "map {" + strings.Join(parts, ", ") + "}"
	}
	return fmt.Sprintf("%T %v", v, v)
}

// longValue is the length above which describe prints a size and hash
// instead of the value itself.
const longValue = 64

func fnv64(s string) uint64 {
	h := fnv.New64a()
	h.Write([]byte(s))
	return h.Sum64()
}

var sectionOrder = []string{"header.", "delivery-annotations.", "message-annotations.", "properties.", "application-properties.", "body", "footer."}

func section(k string) int {
	for i, p := range sectionOrder {
		if strings.HasPrefix(k, p) {
			return i
		}
	}
	return len(sectionOrder)
}

func keys(ms ...map[string]string) []string {
	set := map[string]bool{}
	for _, m := range ms {
		for k := range m {
			set[k] = true
		}
	}
	var out []string
	for k := range set {
		out = append(out, k)
	}
	sort.Slice(out, func(i, j int) bool {
		si, sj := section(out[i]), section(out[j])
		if si != sj {
			return si < sj
		}
		return out[i] < out[j]
	})
	return out
}

func table(hdr []string, rows [][]string) {
	esc := func(s string) string { return strings.ReplaceAll(s, "|", "\\|") }
	line := func(cells []string) {
		for i := range cells {
			cells[i] = esc(cells[i])
		}
		fmt.Println("| " + strings.Join(cells, " | ") + " |")
	}
	line(append([]string(nil), hdr...))
	sep := make([]string, len(hdr))
	for i := range sep {
		sep[i] = "---"
	}
	fmt.Println("|" + strings.Join(sep, "|") + "|")
	for _, r := range rows {
		line(r)
	}
	fmt.Println()
}

func fatal(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "error: "+format+"\n", args...)
	os.Exit(1)
}
