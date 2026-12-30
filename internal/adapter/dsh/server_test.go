package dsh

import (
	"context"
	"encoding/json/v2"
	"net"
	"path/filepath"
	"testing"
	"time"

	"github.com/lvxinrong/squid-relay/internal/adapter"
	c "github.com/lvxinrong/squid-relay/internal/contract"
	"github.com/lvxinrong/squid-relay/internal/ipc"
)

type ingressProbe struct {
	adapter.PluginGateway // unset methods must never be reached
	read, report          int
}

func (p *ingressProbe) Read(_ context.Context, id c.RequestID, s c.Session, in c.ReadInput) (c.Material, error) {
	p.read++
	return c.Material{Revision: in.Revision, Body: "test"}, nil
}
func (p *ingressProbe) Report(_ context.Context, id c.RequestID, s c.Session, in c.Event) error {
	p.report++
	return c.Failure(c.Conflict)
}

func TestPluginIngress(t *testing.T) {
	session := testSession("A")
	d := c.Delivery{BindingID: "binding", DispatchID: "dispatch"}
	g := new(ingressProbe)
	request := func(session c.Session, method c.Method, payload any, want c.Code) {
		t.Helper()
		req, err := c.EncodeRequest("r", method, payload)
		if err != nil {
			t.Fatal(err)
		}
		body, err := json.Marshal(pluginFrame{Session: session, Request: req})
		if err != nil {
			t.Fatal(err)
		}
		raw, err := pluginReply(t.Context(), g, body)
		if err != nil {
			t.Fatal(err)
		}
		res, err := c.DecodeResponse("r", raw)
		if err != nil {
			t.Fatal(err)
		}
		if want == "" {
			m, err := c.DecodeObject[c.Material](res.Result)
			if err != nil || m.Body != "test" || m.Version != "v" {
				t.Fatal("wrong material")
			}
		} else if res.Error == nil || res.Error.Code != want {
			t.Fatalf("%s: got %v, want %s", method, res.Error, want)
		}
	}
	request(session, c.Submit, c.Receipt{Delivery: d, TurnID: "T", Outcome: c.Replied, Answer: "x"}, c.Forbidden)
	request(session, c.Bind, c.BindInput{Session: testSession("B"), Code: "x"}, c.Forbidden)
	request(session, c.Report, c.Event{Delivery: d, Kind: c.HostOffline}, c.Forbidden)
	request(session, c.Report, c.Event{Delivery: d, Kind: c.AcceptBlocked}, c.Conflict)
	foreign := session
	foreign.Terminal = "other"
	request(foreign, c.Accept, d, c.Forbidden)
	request(session, c.Read, c.ReadInput{Delivery: d, Revision: c.Revision{TaskID: "t", RoundID: "r", Version: "v"}}, "")
	if g.read != 1 || g.report != 1 {
		t.Fatal("unexpected gateway calls")
	}
}

func TestListenerExitCancelsPartialFrame(t *testing.T) {
	path := filepath.Join(shortTempDir(t), "dsh.sock")
	ln, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	done := make(chan error, 1)
	go func() { done <- Serve(t.Context(), ln, new(ingressProbe)) }()
	conn, err := net.DialTimeout("unix", path, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err = conn.Write([]byte{0}); err != nil {
		t.Fatal(err)
	}
	ln.Close()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("partial frame blocked shutdown")
	}
	if _, err := ipc.ReadFrame(conn, 1024); err == nil {
		t.Fatal("unexpected response")
	}
}

func TestIngressLossReportsOriginalDelivery(t *testing.T) {
	for _, shared := range []bool{false, true} {
		sink := new(recordingCollector)
		sink.SetReportHook(func(reportCall) error { return c.Failure(c.OutcomeUnknown) })
		a, err := New(Config{SocketPath: "/unused", Collector: sink, PollInterval: time.Hour})
		if err != nil {
			t.Fatal(err)
		}
		b := testBinding("binding", testSession("A"))
		d := c.Delivery{BindingID: b.BindingID, DispatchID: "dispatch"}
		a.ensureWatch(b, d, c.ModeDispatch, "prompt", nil)
		ctx, cancel := context.WithCancel(t.Context())
		if shared {
			cancel()
		}
		err = a.CloseIngress(ctx)
		cancel()
		calls := sink.Reports()
		if shared {
			if err != nil || len(calls) != 0 {
				t.Fatal("reported over retired link")
			}
			continue
		}
		if err == nil || len(calls) != 2 || calls[0].requestID == "" || calls[0] != calls[1] || calls[0].session != b.Session || calls[0].event.Delivery != d || calls[0].event.Kind != c.CollectionBlocked {
			t.Fatal("wrong reminder or replay")
		}
	}
}
