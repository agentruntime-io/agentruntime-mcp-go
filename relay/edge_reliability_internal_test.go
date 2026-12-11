package relay

// Tests of the relay's reliability part (monorepo docs/architecture/EDGE_RELIABILITY_SPEC.md, R4): hello.device,
// stages and reports, device refusals, journal_ack, recheck batches, fencing by epoch, health, register under the
// lock, and the drain (section 7). Run with -race.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// wsEpoch is the welcome frame's epoch.
func wsEpoch(w map[string]any) int64 { return int64(w["epoch"].(float64)) }

// readUntil reads frames until one of type typ (skipping others) and returns it.
func readUntil(t *testing.T, ws *websocket.Conn, typ string) map[string]any {
	t.Helper()
	for i := 0; i < 50; i++ {
		if f := readFrame(t, ws); f["type"] == typ {
			return f
		}
	}
	t.Fatalf("no %s frame", typ)
	return nil
}

func TestEdgeHelloDeviceV2(t *testing.T) {
	b := newFakeEdgeBackend()
	_, ts := newEdgeServer(t, b)
	device := `"device":{"hardware_id":"aa:bb","features":["journal","outbox"],"boot":12,"generation":3,"journal":{"id":"0a1b2c3d","slots":8},` +
		`"outbox":{"ram":64,"persistent":16},"storage":{"persistent":true,"degraded":["budget_low"]}}`
	ws, w := connectReady(t, ts, device)
	if w["generation"] != float64(1) || w["epoch"] != float64(1) {
		t.Fatalf("welcome %v", w)
	}
	b.mu.Lock()
	a := b.announced[0]
	b.mu.Unlock()
	if !strings.Contains(string(a.Device), `"boot":12`) || !strings.Contains(string(a.Device), `"journal":{"id":"0a1b2c3d","slots":8}`) {
		t.Fatalf("announce device %s", a.Device)
	}
	_ = ws.Close()

	for name, bad := range map[string]string{
		"boot not a number":   `"device":{"boot":"x"}`,
		"boot over u32":       `"device":{"boot":4294967296}`,
		"negative generation": `"device":{"generation":-1}`,
		"journal id":          `"device":{"journal":{"id":"XYZ","slots":8}}`,
		"journal slots":       `"device":{"journal":{"id":"0a1b2c3d","slots":2}}`,
		"outbox":              `"device":{"outbox":{"ram":"many"}}`,
		"storage":             `"device":{"storage":[1]}`,
	} {
		t.Run(name, func(t *testing.T) {
			ws, _, err := dialEdge(t, ts, edgeTestKey)
			if err != nil {
				t.Fatal(err)
			}
			sendJSON(t, ws, `{"v":2,"type":"hello","fw":"t","capabilities":`+testCaps+`,`+bad+`}`)
			expectError(t, ws, "invalid_hello")
		})
	}
}

// noEpochBackend answers announces without an epoch: the relay refuses to run such a session.
type noEpochBackend struct{ *fakeEdgeBackend }

func (b noEpochBackend) Announce(ctx context.Context, ep EdgeEndpoint, a EdgeAnnouncement) (EdgeWelcome, error) {
	w, err := b.fakeEdgeBackend.Announce(ctx, ep, a)
	w.Epoch = 0
	return w, err
}

func TestEdgeAnnounceWithoutEpochRefused(t *testing.T) {
	_, ts := newEdgeServer(t, noEpochBackend{newFakeEdgeBackend()})
	ws, _, err := dialEdge(t, ts, edgeTestKey)
	if err != nil {
		t.Fatal(err)
	}
	sendJSON(t, ws, `{"v":2,"type":"hello","fw":"t","capabilities":`+testCaps+`}`)
	expectError(t, ws, "unavailable")
	expectClosed(t, ws)
}

func TestEdgeWelcomeJournalAckAndUnavailable(t *testing.T) {
	b := newFakeEdgeBackend()
	b.journalAck = []int64{9, 7}
	b.unavailable = map[string]map[string]string{"relay1": {"set_relay": "journal_required"}}
	srv, ts := newEdgeServer(t, b)
	ws, w := connectReady(t, ts)
	if got := frameJSON(t, map[string]any{"j": w["journal_ack"], "u": w["unavailable"]}); got != `{"j":[9,7],"u":{"relay1":{"set_relay":"journal_required"}}}` {
		t.Fatalf("welcome %s", got)
	}
	// A pushed welcome keeps the epoch and generation, and carries no journal_ack.
	srv.PushEdgeWelcome("ep_1", EdgeWelcome{Resources: []EdgeResource{{ID: "res_relay1", Key: "relay1"}}, Epoch: 99, Generation: 42, JournalAck: []int64{1},
		Recheck: []EdgeRecheck{{ID: "x"}}})
	p := readFrame(t, ws)
	if p["epoch"] != float64(1) || p["generation"] != float64(1) || p["journal_ack"] != nil || p["recheck"] != nil {
		t.Fatalf("pushed welcome %v", p)
	}
	// SendEdgeJournalAck (the router, after its own report of a waited command answered retire).
	if !srv.SendEdgeJournalAck("ep_1", []int64{12}) {
		t.Fatal("journal_ack not sent")
	}
	if f := readFrame(t, ws); frameJSON(t, f) != `{"seqs":[12],"type":"journal_ack","v":2}` {
		t.Fatalf("journal_ack %v", f)
	}
	if srv.SendEdgeJournalAck("ep_2", []int64{1}) || srv.SendEdgeJournalAck("ep_1", nil) {
		t.Fatal("journal_ack to nobody")
	}
}

// TestEdgeStagesKeepWaiterAndReport: stages are reported and remembered; the wait ends with the last stage; the
// ack that comes later is reported (with the seq the relay sent) and, retired, answered with journal_ack.
func TestEdgeStagesKeepWaiterAndReport(t *testing.T) {
	b := newFakeEdgeBackend()
	b.reportAnswer = func(r EdgeCommandReport) (EdgeReportAnswer, error) {
		return EdgeReportAnswer{Changed: true, Retire: r.Report == EdgeReportDone}, nil
	}
	srv, ts := newEdgeServer(t, b)
	ws, w := connectReady(t, ts)
	res := make(chan EdgeCommandResult, 1)
	go func() {
		res <- srv.SendEdgeCommand(t.Context(), "ep_1", EdgeCommand{ID: "cmd_j", Resource: "relay1", Command: "set_relay", Args: json.RawMessage(`{"on":true}`),
			Epoch: wsEpoch(w), Seq: 31, Journal: true, Timeout: 300 * time.Millisecond, TTL: 2 * time.Second})
	}()
	if f := readFrame(t, ws); f["type"] != "command" || f["seq"] != float64(31) || f["journal"] != true {
		t.Fatalf("command %v", f)
	}
	sendJSON(t, ws, `{"v":2,"type":"stage","id":"cmd_j","stage":"received"}`)
	sendJSON(t, ws, `{"v":2,"type":"stage","id":"cmd_j","stage":"executing"}`)
	r := <-res
	if r.Status != EdgeCommandUnknown || r.UnknownReason != EdgeUnknownNoAck || r.Stage != EdgeStageExecuting {
		t.Fatalf("result %+v", r)
	}
	edgeWaitFor(t, "two stage reports", func() bool { return len(b.reportsSnapshot()) == 2 })
	sendJSON(t, ws, `{"v":2,"type":"ack","id":"cmd_j","status":"done","result":{"relay":true},"replayed":true,"recorded":true}`)
	if f := readUntil(t, ws, "journal_ack"); frameJSON(t, f) != `{"seqs":[31],"type":"journal_ack","v":2}` {
		t.Fatalf("journal_ack %v", f)
	}
	reps := b.reportsSnapshot()
	if len(reps) != 3 || reps[0].Report != EdgeReportReceived || reps[1].Report != EdgeReportExecuting || reps[0].Seq != 31 || reps[1].Seq != 31 ||
		reps[2].Report != EdgeReportDone || reps[2].Seq != 31 || string(reps[2].Result) != `{"relay":true}` || reps[2].Recorded == nil || !*reps[2].Recorded {
		t.Fatalf("reports %+v", reps)
	}
	// The answer's own seq wins when control names one (an ack on a later connection: the relay did not know it).
	b.mu.Lock()
	b.reportAnswer = func(r EdgeCommandReport) (EdgeReportAnswer, error) {
		return EdgeReportAnswer{Changed: true, Retire: true, Seq: 77}, nil
	}
	b.mu.Unlock()
	sendJSON(t, ws, `{"v":2,"type":"ack","id":"cmd_other_conn","status":"failed","error":"jam"}`)
	if f := readUntil(t, ws, "journal_ack"); frameJSON(t, f) != `{"seqs":[77],"type":"journal_ack","v":2}` {
		t.Fatalf("journal_ack %v", f)
	}
	if r := b.reportsSnapshot()[3]; r.Seq != 0 || r.Report != EdgeReportFailed || r.Error != "jam" {
		t.Fatalf("report of an unknown command %+v", r)
	}
	// A waited ack answers the caller with replayed and recorded, and is not reported by the relay.
	go func() {
		res <- srv.SendEdgeCommand(t.Context(), "ep_1", EdgeCommand{ID: "cmd_w", Resource: "relay1", Command: "set_relay", Epoch: wsEpoch(w), Seq: 32, Timeout: 2 * time.Second})
	}()
	readUntil(t, ws, "command")
	sendJSON(t, ws, `{"v":2,"type":"ack","id":"cmd_w","status":"done","replayed":true,"recorded":false}`)
	if r := <-res; r.Status != EdgeCommandDone || !r.Replayed || r.Recorded == nil || *r.Recorded {
		t.Fatalf("waited ack %+v", r)
	}
	time.Sleep(50 * time.Millisecond)
	if n := len(b.reportsSnapshot()); n != 4 {
		t.Fatalf("a waited ack is the caller's to report: %d reports", n)
	}
}

// TestEdgeDeviceRefusals: a refusal code means not executed: the caller gets failed with NotExecuted, and the relay
// reports the refusal (it is the relay's report, not the caller's). Other device errors stay plain failures.
func TestEdgeDeviceRefusals(t *testing.T) {
	b := newFakeEdgeBackend()
	srv, ts := newEdgeServer(t, b)
	ws, w := connectReady(t, ts)
	for i, code := range []string{"stale_session", "expired", "stale_command", "superseded", "journal_full", "journal_busy", "storage_failed"} {
		id := fmt.Sprintf("cmd_r%d", i)
		res := make(chan EdgeCommandResult, 1)
		go func() {
			res <- srv.SendEdgeCommand(t.Context(), "ep_1", EdgeCommand{ID: id, Resource: "relay1", Command: "set_relay", Epoch: wsEpoch(w), Seq: int64(100 + i), Timeout: 2 * time.Second})
		}()
		readUntil(t, ws, "command")
		sendJSON(t, ws, map[string]any{"v": 2, "type": "error", "id": id, "code": code, "message": "no"})
		if r := <-res; r.Status != EdgeCommandFailed || !r.NotExecuted || r.Code != code {
			t.Fatalf("%s: %+v", code, r)
		}
		edgeWaitFor(t, "refusal report", func() bool { return len(b.reportsSnapshot()) == i+1 })
		if r := b.reportsSnapshot()[i]; r.Report != EdgeReportRefused || r.Code != code || r.Seq != int64(100+i) || r.ID != id {
			t.Fatalf("%s report %+v", code, r)
		}
	}
	// A refusal for a command nobody waits for is still reported.
	sendJSON(t, ws, `{"v":2,"type":"error","id":"cmd_gone","code":"superseded"}`)
	edgeWaitFor(t, "unwaited refusal report", func() bool { return len(b.reportsSnapshot()) == 8 })
	// An admission deadline under 500 ms: not sent, expired, reported.
	r := srv.SendEdgeCommand(t.Context(), "ep_1", EdgeCommand{ID: "cmd_late", Resource: "relay1", Command: "set_relay", Epoch: wsEpoch(w), Seq: 5, TTL: 100 * time.Millisecond})
	if r.Status != EdgeCommandFailed || r.Code != "expired" || !r.NotExecuted {
		t.Fatalf("short ttl %+v", r)
	}
	edgeWaitFor(t, "expiry report", func() bool { return len(b.reportsSnapshot()) == 9 })
	if r := b.reportsSnapshot()[8]; r.Report != EdgeReportExpired || r.Seq != 5 {
		t.Fatalf("expiry report %+v", r)
	}
}

// TestEdgeEpochFencing: a command for another epoch is never sent; a re-hello on the same socket takes a new epoch
// (race 1 of section 8.5); every backend call carries the session's epoch; stale_session from the backend closes the
// connection with reason replaced.
func TestEdgeEpochFencing(t *testing.T) {
	b := newFakeEdgeBackend()
	srv, ts := newEdgeServer(t, b)
	ws, w := connectReady(t, ts)
	if wsEpoch(w) != 1 || srv.EdgeEpoch("ep_1") != 1 {
		t.Fatalf("epoch %v", w["epoch"])
	}
	for _, e := range []int64{0, 2} {
		if r := srv.SendEdgeCommand(t.Context(), "ep_1", EdgeCommand{Resource: "relay1", Command: "set_relay", Epoch: e}); r.Status != EdgeCommandNotConnected || r.Code != EdgeCodeStaleSession {
			t.Fatalf("epoch %d: %+v", e, r)
		}
	}
	// Re-hello: epoch 2. A command for epoch 1 is refused, one for epoch 2 goes out carrying it.
	sendJSON(t, ws, `{"v":2,"type":"hello","fw":"test-1.1","capabilities":`+testCaps+`,"device":{"boot":4}}`)
	if w2 := readUntil(t, ws, "welcome"); wsEpoch(w2) != 2 {
		t.Fatalf("re-hello welcome %v", w2)
	}
	if r := srv.SendEdgeCommand(t.Context(), "ep_1", EdgeCommand{Resource: "relay1", Command: "set_relay", Epoch: 1}); r.Code != EdgeCodeStaleSession {
		t.Fatalf("old epoch after re-hello: %+v", r)
	}
	go srv.SendEdgeCommand(t.Context(), "ep_1", EdgeCommand{ID: "cmd_e2", Resource: "relay1", Command: "set_relay", Epoch: 2, Timeout: 200 * time.Millisecond})
	if f := readUntil(t, ws, "command"); f["epoch"] != float64(2) {
		t.Fatalf("command %v", f)
	}
	// Every call carries epoch 2 now.
	sendJSON(t, ws, `{"v":2,"type":"event","id":"1.4.1","resource":"sensor","event":"tick"}`)
	readUntil(t, ws, "event_ack")
	sendJSON(t, ws, `{"v":2,"type":"state","resource":"relay1","state":{"relay":true},"sseq":1}`)
	sendJSON(t, ws, `{"v":2,"type":"health","storage":{"persistent":false}}`)
	sendJSON(t, ws, `{"v":2,"type":"stage","id":"cmd_e2","stage":"received"}`)
	edgeWaitFor(t, "calls", func() bool {
		b.mu.Lock()
		defer b.mu.Unlock()
		return len(b.states) == 1 && len(b.health) == 1 && len(b.reports) == 1
	})
	b.mu.Lock()
	if b.eventEpochs[0] != 2 || b.states[0].Epoch != 2 || b.states[0].Boot != 4 || b.reportEpochs[0] != 2 {
		b.mu.Unlock()
		t.Fatalf("epochs: events %v state %+v reports %v", b.eventEpochs, b.states[0], b.reportEpochs)
	}
	b.reportAnswer = func(EdgeCommandReport) (EdgeReportAnswer, error) { return EdgeReportAnswer{}, ErrEdgeStaleSession }
	b.mu.Unlock()
	// The old session's report is refused by control (409 stale_session): the relay closes the connection.
	sendJSON(t, ws, `{"v":2,"type":"stage","id":"cmd_e2","stage":"executing"}`)
	if f := readUntil(t, ws, "close"); f["reason"] != EdgeCloseReplaced {
		t.Fatalf("close %v", f)
	}
	expectClosed(t, ws)

	// The same through a refusal code, from the state route.
	b.mu.Lock()
	b.stateErr = &EdgeRefusal{Code: EdgeCodeStaleSession, Message: "stale"}
	b.mu.Unlock()
	ws, _ = connectReady(t, ts)
	sendJSON(t, ws, `{"v":2,"type":"state","resource":"relay1","state":{"relay":true},"sseq":2}`)
	if f := readUntil(t, ws, "close"); f["reason"] != EdgeCloseReplaced {
		t.Fatalf("close %v", f)
	}
}

// TestEdgeRegisterMarksReplacedNotReady: a reconnect takes the old session out of dispatch inside the table lock,
// before the old session's close runs (section 8.3).
func TestEdgeRegisterMarksReplacedNotReady(t *testing.T) {
	b := newFakeEdgeBackend()
	srv, ts := newEdgeServer(t, b)
	connectReady(t, ts)
	old := srv.edgeTable().get("ep_1")
	if old == nil || !old.isReady() {
		t.Fatal("first session not ready")
	}
	ec := newEdgeConn(srv, &nopWire{}, EdgeIdentity{EndpointID: "ep_1", TenantID: "t1"})
	if got := srv.edgeTable().register(ec); got != old {
		t.Fatal("register did not return the replaced session")
	}
	if old.isReady() {
		t.Fatal("the replaced session is still ready once register returned")
	}
	srv.edgeTable().unregister(ec)
	old.closeWithReason(EdgeCloseReplaced)
}

// nopWire is an EdgeWire that carries nothing.
type nopWire struct{}

func (*nopWire) ReadFrame() ([]byte, bool, error) { return nil, false, errors.New("closed") }
func (*nopWire) WriteFrame([]byte) error          { return nil }
func (*nopWire) SendClose(string)                 {}
func (*nopWire) Close() error                     { return nil }
func (*nopWire) SetReadLimit(int64)               {}
func (*nopWire) SetReadDeadline(time.Time) error  { return nil }
func (*nopWire) OwnsKeepalive() bool              { return false }
func (*nopWire) Transport() string                { return EdgeTransportWS }

func recheckItems(from, n int) []EdgeRecheck {
	out := make([]EdgeRecheck, 0, n)
	for i := from; i < from+n; i++ {
		out = append(out, EdgeRecheck{ID: fmt.Sprintf("cmd_%03d", i), Seq: int64(i), Generation: 1, Boot: 1, Tracking: "journal"})
	}
	return out
}

func itemIDs(f map[string]any, key string) []string {
	var ids []string
	items, _ := f[key].([]any)
	for _, it := range items {
		ids = append(ids, it.(map[string]any)["id"].(string))
	}
	return ids
}

// TestEdgeRecheckBatches is the acceptance test "more than 32 unresolved commands" (section 12.2) on the relay: 80
// unknowns resolved over three batches in one session, and attempts counted only for completed frames.
func TestEdgeRecheckBatches(t *testing.T) {
	b := newFakeEdgeBackend()
	b.recheck, b.recheckMore = recheckItems(0, 32), true
	b.nextBatches = [][]EdgeRecheck{recheckItems(32, 32), recheckItems(64, 16)}
	srv, ts := newEdgeServer(t, b)
	srv.edgeRecheckWait, srv.edgeRecheckComplete = 100*time.Millisecond, 400*time.Millisecond
	ws, w := connectReady(t, ts)
	if ids := itemIDs(w, "recheck"); len(ids) != 32 || w["recheck_more"] != true {
		t.Fatalf("welcome batch %d more=%v", len(ids), w["recheck_more"])
	}

	// Batch 1: the device answers every item; the next batch comes at once.
	statuses := []string{"done", "failed", "executing", "not_executed", "forgotten"}
	for i := 0; i < 32; i++ {
		st := statuses[i%len(statuses)]
		frame := map[string]any{"v": 2, "type": "outcome", "id": fmt.Sprintf("cmd_%03d", i), "seq": i, "status": st}
		if i == 2 {
			frame["interrupted"] = true
		}
		sendJSON(t, ws, frame)
	}
	f := readUntil(t, ws, "recheck")
	if ids := itemIDs(f, "items"); len(ids) != 32 || ids[0] != "cmd_032" || f["more"] != true {
		t.Fatalf("batch 2: %d items %v more=%v", len(ids), ids[:1], f["more"])
	}
	fr := b.framesSnapshot()
	if len(fr) != 1 || !fr[0].Completed || len(fr[0].Items) != 32 || len(fr[0].Answered) != 32 {
		t.Fatalf("frame 1 %+v", fr)
	}
	want := map[string]string{"cmd_000": "done", "cmd_001": "failed", "cmd_002": EdgeReportRecheckInterrupted, "cmd_007": EdgeReportRecheckExecuting,
		"cmd_003": EdgeReportRecheckNotExecuted, "cmd_004": EdgeReportRecheckForgotten}
	edgeWaitFor(t, "32 reports", func() bool { return len(b.reportsSnapshot()) == 32 })
	for _, r := range b.reportsSnapshot() {
		if wr, ok := want[r.ID]; ok && r.Report != wr {
			t.Fatalf("%s reported %s, want %s", r.ID, r.Report, wr)
		}
	}

	// Batch 2: one answer; after the 30 s wait (100 ms here) the frame is reported completed and batch 3 comes.
	sendJSON(t, ws, `{"v":2,"type":"outcome","id":"cmd_040","seq":40,"status":"done"}`)
	f = readUntil(t, ws, "recheck")
	if ids := itemIDs(f, "items"); len(ids) != 16 || ids[0] != "cmd_064" || f["more"] != false {
		t.Fatalf("batch 3: %v more=%v", ids, f["more"])
	}
	fr = b.framesSnapshot()
	if len(fr) != 2 || !fr[1].Completed || len(fr[1].Answered) != 1 || fr[1].Answered[0] != "cmd_040" {
		t.Fatalf("frame 2 %+v", fr[1])
	}

	// Batch 3: no answer at all. Not reported at the 30 s mark: only once the session stayed up 60 s after sending
	// (400 ms here) does the attempt count as completed.
	start := time.Now()
	edgeWaitFor(t, "frame 3", func() bool { return len(b.framesSnapshot()) == 3 })
	if el := time.Since(start); el < 250*time.Millisecond {
		t.Fatalf("an unanswered frame was reported after %s, before the completion time", el)
	}
	fr = b.framesSnapshot()
	if !fr[2].Completed || len(fr[2].Answered) != 0 || len(fr[2].Items) != 16 {
		t.Fatalf("frame 3 %+v", fr[2])
	}
	// Control answers none: the chain stops.
	time.Sleep(200 * time.Millisecond)
	if n := len(b.framesSnapshot()); n != 3 {
		t.Fatalf("%d frames after control answered none", n)
	}
	_ = ws.Close()
}

// TestEdgeRecheckFrameNotCountedWhenSessionEnds: a frame without answers whose session ends before 60 s is not
// reported (its attempt did not complete).
func TestEdgeRecheckFrameNotCountedWhenSessionEnds(t *testing.T) {
	b := newFakeEdgeBackend()
	b.recheck = recheckItems(0, 3)
	srv, ts := newEdgeServer(t, b)
	srv.edgeRecheckWait, srv.edgeRecheckComplete = 50*time.Millisecond, 300*time.Millisecond
	ws, _ := connectReady(t, ts)
	time.Sleep(100 * time.Millisecond)
	_ = ws.Close()
	time.Sleep(400 * time.Millisecond)
	if fr := b.framesSnapshot(); len(fr) != 0 {
		t.Fatalf("frames %+v", fr)
	}
}

func TestEdgeMidSessionRecheck(t *testing.T) {
	b := newFakeEdgeBackend()
	srv, ts := newEdgeServer(t, b)
	srv.edgeRecheckWait, srv.edgeRecheckComplete = time.Hour, time.Hour
	ws, _ := connectReady(t, ts)
	if srv.SendEdgeRecheck("ep_1", nil) {
		t.Fatal("empty recheck sent")
	}
	if !srv.SendEdgeRecheck("ep_1", recheckItems(5, 2)) {
		t.Fatal("recheck not sent")
	}
	f := readFrame(t, ws)
	if f["type"] != "recheck" || f["more"] != false || strings.Join(itemIDs(f, "items"), ",") != "cmd_005,cmd_006" {
		t.Fatalf("recheck frame %v", f)
	}
	if srv.SendEdgeRecheck("ep_1", recheckItems(9, 1)) {
		t.Fatal("a second recheck frame while one waits")
	}
	sendJSON(t, ws, `{"v":2,"type":"outcome","id":"cmd_005","seq":5,"status":"not_executed"}`)
	sendJSON(t, ws, `{"v":2,"type":"ack","id":"cmd_006","status":"done"}`) // an ack answers its item too
	edgeWaitFor(t, "frame reported", func() bool { return len(b.framesSnapshot()) == 1 })
	if fr := b.framesSnapshot()[0]; !fr.Completed || len(fr.Answered) != 2 {
		t.Fatalf("frame %+v", fr)
	}
	if r := b.reportsSnapshot(); len(r) != 2 || r[0].Report != EdgeReportRecheckNotExecuted || r[1].Report != EdgeReportDone || r[1].Seq != 6 {
		t.Fatalf("reports %+v", r)
	}
}

func TestEdgeHealthForwarding(t *testing.T) {
	b := newFakeEdgeBackend()
	_, ts := newEdgeServer(t, b)
	ws, _ := connectReady(t, ts)
	sendJSON(t, ws, `{"v":2,"type":"health","storage":{"persistent":true,"degraded":["budget_low"]}}`)
	edgeWaitFor(t, "health", func() bool { b.mu.Lock(); defer b.mu.Unlock(); return len(b.health) == 1 })
	sendJSON(t, ws, `{"v":2,"type":"health","storage":{"persistent":true,"degraded":["budget_low"]}}`)
	sendJSON(t, ws, `{"v":2,"type":"health","storage":{"persistent":true,"degraded":["journal_full"]}}`) // a change, but within 10 s
	sendJSON(t, ws, `{"v":2,"type":"ping","id":"x"}`)
	readUntil(t, ws, "pong")
	b.mu.Lock()
	n := len(b.health)
	b.mu.Unlock()
	if n != 1 {
		t.Fatalf("%d health blocks forwarded within 5 minutes", n)
	}

	// The limiter itself: every 5 minutes, or a changed degraded list after 10 s.
	l := newEdgeLimits(time.Now())
	t0 := time.Now()
	for _, c := range []struct {
		at       time.Duration
		degraded string
		want     bool
	}{
		{0, "", true}, {time.Minute, "", false}, {5 * time.Second, "budget_low", false}, {11 * time.Second, "budget_low", true},
		{30 * time.Second, "budget_low", false}, {11*time.Second + 5*time.Minute, "budget_low", true},
	} {
		if got := l.takeHealth(c.degraded, t0.Add(c.at)); got != c.want {
			t.Fatalf("at %s degraded %q: %v", c.at, c.degraded, got)
		}
	}
}

// ---------------------------------------------------------------------------------------------------------------
// Drain (section 7).

func TestEdgeDrainWebSocket(t *testing.T) {
	b := newFakeEdgeBackend()
	srv, ts := newEdgeServer(t, b)
	ws, w := connectReady(t, ts)
	epoch := wsEpoch(w)
	edgeWaitFor(t, "online", func() bool { c, _, _, _ := b.snapshot(); return len(c) == 1 })

	// Two commands in flight: one the device acks during the window, one it never acks (only a stage).
	answered := make(chan EdgeCommandResult, 1)
	silent := make(chan EdgeCommandResult, 1)
	go func() {
		answered <- srv.SendEdgeCommand(t.Context(), "ep_1", EdgeCommand{ID: "cmd_a", Resource: "relay1", Command: "set_relay", Epoch: epoch, Timeout: 30 * time.Second})
	}()
	readUntil(t, ws, "command")
	go func() {
		silent <- srv.SendEdgeCommand(t.Context(), "ep_1", EdgeCommand{ID: "cmd_s", Resource: "relay1", Command: "set_relay", Epoch: epoch, Timeout: 30 * time.Second})
	}()
	readUntil(t, ws, "command")
	sendJSON(t, ws, `{"v":2,"type":"stage","id":"cmd_s","stage":"executing"}`)

	reports := make(chan EdgeDrainReport, 1)
	start := time.Now()
	go func() {
		reports <- srv.Drain(context.Background(), EdgeDrainOptions{Window: 800 * time.Millisecond, ReconnectSpread: 3 * time.Second, FlushTimeout: 2 * time.Second})
	}()
	edgeWaitFor(t, "draining", srv.Draining)

	// t=0: no new sessions, no new dispatch, no pushes.
	if _, resp, err := dialEdge(t, ts, edgeTestKey); err == nil || resp == nil || resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("connect while draining: %v %v", resp, err)
	} else if ra, _ := strconv.Atoi(resp.Header.Get("Retry-After")); ra < 1 || ra > 4 {
		t.Fatalf("Retry-After %q", resp.Header.Get("Retry-After"))
	}
	if r := srv.SendEdgeCommand(t.Context(), "ep_1", EdgeCommand{Resource: "relay1", Command: "set_relay", Epoch: epoch}); r.Status != EdgeCommandNotConnected || r.Code != EdgeCodeRouterDraining {
		t.Fatalf("dispatch while draining: %+v", r)
	}
	if srv.PushEdgeWelcome("ep_1", EdgeWelcome{}) || srv.SendEdgeDesired("ep_1", "res_relay1", json.RawMessage(`{"relay":true}`)) ||
		srv.SendEdgeRecheck("ep_1", recheckItems(0, 1)) || srv.SendEdgeJournalAck("ep_1", []int64{1}) || srv.SendEdgeOTA("ep_1", "", json.RawMessage(testOffer)) ||
		srv.EdgeEpoch("ep_1") != 0 || srv.EdgeConnected("ep_1") {
		t.Fatal("a push went out while draining")
	}

	// In the window: acks, events and reports still flow.
	sendJSON(t, ws, `{"v":2,"type":"ack","id":"cmd_a","status":"done"}`)
	if r := <-answered; r.Status != EdgeCommandDone {
		t.Fatalf("in-flight ack during the window: %+v", r)
	}
	sendJSON(t, ws, `{"v":2,"type":"event","id":"1.1.1","resource":"sensor","event":"tick"}`)
	expectEventAck(t, ws, []string{"1.1.1"}, nil)

	// Window end: the silent command ends unknown router_shutdown, keeping its stage; close with a reconnect hint.
	r := <-silent
	if r.Status != EdgeCommandUnknown || r.UnknownReason != EdgeUnknownRouterShutdown || r.Stage != EdgeStageExecuting {
		t.Fatalf("silent command %+v", r)
	}
	if el := time.Since(start); el < 700*time.Millisecond {
		t.Fatalf("the window ended after %s with a command in flight", el)
	}
	f := readUntil(t, ws, "close")
	if after := f["reconnect_after_ms"].(float64); f["reason"] != EdgeCloseServerShutdown || after < 1000 || after > 3000 {
		t.Fatalf("close %v", f)
	}
	expectClosed(t, ws)
	rep := <-reports
	if rep.Connections != 1 || rep.CommandsUnknown != 1 || rep.Flushed != 1 || rep.Unflushed != 0 || rep.Took > 5*time.Second {
		t.Fatalf("report %+v", rep)
	}
	// The flush delivered the offline report, with reason server_shutdown and the session's epoch.
	c, _, _, _ := b.snapshot()
	if last := c[len(c)-1]; last.Status != EdgeOffline || last.Reason != EdgeCloseServerShutdown || last.Epoch != epoch {
		t.Fatalf("offline %+v", last)
	}
	if again := srv.Drain(context.Background(), EdgeDrainOptions{}); again.Connections != 0 {
		t.Fatalf("a second drain did something: %+v", again)
	}
}

func TestEdgeDrainEndsEarlyWhenIdle(t *testing.T) {
	b := newFakeEdgeBackend()
	srv, ts := newEdgeServer(t, b)
	var socks []*websocket.Conn
	for _, key := range []string{edgeTestKey, "are_ep_2_secretsecret"} {
		b.mu.Lock()
		b.keys["are_ep_2_secretsecret"] = EdgeIdentity{EndpointID: "ep_2", TenantID: "t1", Status: "active"}
		b.mu.Unlock()
		ws, _, err := dialEdge(t, ts, key)
		if err != nil {
			t.Fatal(err)
		}
		sendJSON(t, ws, `{"v":2,"type":"hello","fw":"t","capabilities":`+testCaps+`}`)
		readUntil(t, ws, "welcome")
		socks = append(socks, ws)
	}
	start := time.Now()
	rep := srv.Drain(context.Background(), EdgeDrainOptions{Window: 10 * time.Second})
	if rep.Connections != 2 || rep.Flushed != 2 || time.Since(start) > 4*time.Second {
		t.Fatalf("idle drain %+v after %s", rep, time.Since(start))
	}
	var wg sync.WaitGroup
	for _, ws := range socks {
		wg.Add(1)
		go func(ws *websocket.Conn) {
			defer wg.Done()
			_ = ws.SetReadDeadline(time.Now().Add(3 * time.Second))
			for {
				_, data, err := ws.ReadMessage()
				if err != nil {
					return
				}
				var m map[string]any
				_ = json.Unmarshal(data, &m)
				if m["type"] == "close" && m["reason"] != EdgeCloseServerShutdown {
					t.Errorf("close %v", m)
				}
			}
		}(ws)
	}
	wg.Wait()
}

func TestEdgeDrainSettings(t *testing.T) {
	srv := &Server{Config: ServerConfig{EdgeDrainWindow: time.Minute, EdgeReconnectSpread: 7 * time.Second}}
	o := srv.drainSettings(EdgeDrainOptions{})
	if o.Window != EdgeMaxDrainWindow || o.ReconnectSpread != 7*time.Second || o.FlushTimeout != EdgeDefaultFlushTimeout {
		t.Fatalf("settings %+v", o)
	}
	o = (&Server{}).drainSettings(EdgeDrainOptions{})
	if o.Window != EdgeDefaultDrainWindow || o.ReconnectSpread != EdgeDefaultReconnectSpread {
		t.Fatalf("defaults %+v", o)
	}
	// Section 7.1: window + close grace + flush + hooks + HTTP shutdown fit the Fargate default of 30 s.
	if EdgeDefaultDrainWindow+edgeCloseGrace+EdgeDefaultFlushTimeout+5*time.Second+2*time.Second > 25*time.Second {
		t.Fatal("the default drain does not fit in 25 s")
	}
	for i := 0; i < 200; i++ {
		if h := srv.edgeReconnectHint(); h < time.Second || h > 7*time.Second {
			t.Fatalf("hint %s", h)
		}
	}
}

func TestServerConfigFromEnvReadsReliabilitySettings(t *testing.T) {
	t.Setenv("RELAY_EDGE_DRAIN_WINDOW_S", "15")
	t.Setenv("RELAY_EDGE_RECONNECT_SPREAD_S", "30")
	t.Setenv("RELAY_EDGE_REPLAY_PER_S", "250")
	c := ServerConfigFromEnv()
	if c.EdgeDrainWindow != 15*time.Second || c.EdgeReconnectSpread != 30*time.Second || c.EdgeReplayPerSecond != 250 {
		t.Fatalf("config %+v", c)
	}
}
