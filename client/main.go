// Command client publishes AMQP 1.0 messages to one RabbitMQ node,
// consumes them over AMQP 1.0 from the same or a federated node, and
// reports how each message section survived the trip.
package main

import (
	"context"
	"encoding/json"
	"fmt"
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

	for _, body := range []string{"data", "amqp-value"} {
		fieldTable(ctx, conns, body)
	}
	idTable(ctx, conns)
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
	if err := send(ctx, conns[p.pubHost], p.pubAddr, msg); err != nil {
		return nil, err
	}
	rctx, cancel := context.WithTimeout(ctx, receiveTimeout)
	defer cancel()
	got, err := r.Receive(rctx, nil)
	if err != nil {
		return nil, fmt.Errorf("receive %s: %w", p.subAddr, err)
	}
	return got, r.AcceptMessage(ctx, got)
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
			amqp.Symbol("x-opt-symbol"):        amqp.Symbol("a-symbol"),
			amqp.Symbol("x-opt-int"):           int32(-42),
			amqp.Symbol("x-opt-long"):          int64(1) << 40,
			amqp.Symbol("x-opt-ulong"):         uint64(1) << 63,
			amqp.Symbol("x-opt-bool"):          true,
			amqp.Symbol("x-opt-double"):        3.25,
			amqp.Symbol("x-opt-timestamp"):     fixedTime,
			amqp.Symbol("x-opt-binary"):        []byte{0xff, 0xfe},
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
			"app-int":             int32(-42),
			"app-long":            int64(1) << 40,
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
	fmt.Println("Each cell compares what the consumer received with what was sent.")
	fmt.Println()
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
	return ""
}

// idTable sends one message per identifier type, because each type takes
// a different conversion path.
func idTable(ctx context.Context, conns map[string]*amqp.Session) {
	ids := []struct {
		name string
		v    any
	}{
		{"string", "id-1"},
		{"uuid", amqp.UUID{0xa, 0xb, 0xc, 0xd, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12}},
		{"ulong", uint64(99)},
		{"binary", []byte{0xde, 0xad, 0xbe, 0xef}},
	}
	fmt.Println("## message-id and correlation-id by type")
	fmt.Println()
	hdr := []string{"field", "sent"}
	for _, p := range fieldPaths {
		hdr = append(hdr, p.name)
	}
	var rows [][]string
	for _, id := range ids {
		msgs := make([]map[string]string, len(fieldPaths))
		for i, p := range fieldPaths {
			m := &amqp.Message{
				Properties: &amqp.MessageProperties{MessageID: id.v, CorrelationID: id.v},
				Data:       [][]byte{[]byte("id test")},
			}
			got, err := roundTrip(ctx, conns, p, m)
			if err != nil {
				fatal("%s (id %s): %v", p.name, id.name, err)
			}
			msgs[i] = flatten(got)
		}
		for _, f := range []string{"properties.message-id", "properties.correlation-id"} {
			s := describe(id.v)
			row := []string{f + " (" + id.name + ")", s}
			for _, r := range msgs {
				row = append(row, cell(s, true, r, f))
			}
			rows = append(rows, row)
		}
	}
	table(hdr, rows)
}

func delayTable(ctx context.Context, conns map[string]*amqp.Session) {
	const delay = 5 * time.Second
	fmt.Println("## x-opt-delivery-time")
	fmt.Println()
	fmt.Printf("Each message carries `x-opt-delivery-time = publish time + %s`. ", delay)
	fmt.Printf("\"first delivery\" is the time from publish to delivery. ")
	fmt.Printf("\"after modified\" is the time from settling the first delivery with a `modified` outcome, ")
	fmt.Printf("whose annotations set `x-opt-delivery-time = settle time + %s`, to redelivery. ", delay)
	fmt.Println("\"held by\" is the first queue the management API reported holding the message, polled every 250 ms.")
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

	start := time.Now()
	msg := &amqp.Message{
		Header:      &amqp.MessageHeader{Durable: true},
		Annotations: amqp.Annotations{amqp.Symbol("x-opt-delivery-time"): deliveryTime(start.Add(delay), enc)},
		Data:        [][]byte{[]byte("delay test")},
	}
	if err := send(ctx, conns[p.pubHost], p.pubAddr, msg); err != nil {
		return 0, "", 0, err
	}

	type result struct {
		m   *amqp.Message
		err error
	}
	ch := make(chan result, 1)
	go func() {
		rctx, cancel := context.WithTimeout(ctx, receiveTimeout)
		defer cancel()
		m, err := r.Receive(rctx, nil)
		ch <- result{m, err}
	}()

	// Poll until a watched queue reports the message or it is delivered.
	held := "(delivered before any queue reported it)"
	var res result
	poll := time.NewTicker(250 * time.Millisecond)
	defer poll.Stop()
wait:
	for {
		select {
		case res = <-ch:
			break wait
		case <-poll.C:
			if h := holders(p.watch); h != "" && held[0] == '(' {
				held = h
			}
		}
	}
	if res.err != nil {
		return 0, "", 0, res.err
	}
	first := time.Since(start)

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
	return first, held, again, r.AcceptMessage(ctx, m2)
}

func secs(d time.Duration) string { return fmt.Sprintf("%.3f s", d.Seconds()) }

type mgmtQueue struct {
	Name     string `json:"name"`
	Messages int    `json:"messages"`
}

func mgmtGet(host, path string, v any) error {
	req, err := http.NewRequest("GET", "http://"+host+":15672"+path, nil)
	if err != nil {
		return err
	}
	req.SetBasicAuth(user, pass)
	resp, err := http.DefaultClient.Do(req)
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
func holders(ws []watch) string {
	var out []string
	for _, w := range ws {
		var qs []mgmtQueue
		if err := mgmtGet(w.host, "/api/queues/%2F?columns=name,messages", &qs); err != nil {
			out = append(out, w.host+": "+err.Error())
			continue
		}
		for _, q := range qs {
			match := q.Name == w.queue || (w.queue == "" && strings.HasPrefix(q.Name, "federation:"))
			if match && q.Messages > 0 {
				out = append(out, fmt.Sprintf("%s `%s` (%d)", w.host, q.Name, q.Messages))
			}
		}
	}
	return strings.Join(out, ", ")
}

func brokerVersion(host string) string {
	var o struct {
		RabbitMQVersion string `json:"rabbitmq_version"`
	}
	if err := mgmtGet(host, "/api/overview", &o); err != nil {
		return "unknown (" + err.Error() + ")"
	}
	return o.RabbitMQVersion
}

// flatten maps every field present in msg to "type value".
func flatten(m *amqp.Message) map[string]string {
	f := map[string]string{}
	if h := m.Header; h != nil {
		f["header.durable"] = describe(h.Durable)
		f["header.priority"] = describe(h.Priority)
		f["header.ttl"] = fmt.Sprintf("milliseconds %d", h.TTL.Milliseconds())
		f["header.first-acquirer"] = describe(h.FirstAcquirer)
		f["header.delivery-count"] = describe(h.DeliveryCount)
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
		f["body"] = "data " + describe(m.Data[0])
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
