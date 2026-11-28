package scheduler

import (
	"context"
	"net"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
)

// A small PostgreSQL protocol peer returns query outcomes without a database.
func metricStore(t *testing.T, reply func(string, *pgproto3.Backend)) Store {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		backend := pgproto3.NewBackend(conn, conn)
		if _, err := backend.ReceiveStartupMessage(); err != nil {
			t.Error(err)
			return
		}
		backend.Send(&pgproto3.AuthenticationOk{})
		backend.Send(&pgproto3.ParameterStatus{Name: "client_encoding", Value: "UTF8"})
		backend.Send(&pgproto3.ParameterStatus{Name: "standard_conforming_strings", Value: "on"})
		backend.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
		if err := backend.Flush(); err != nil {
			t.Error(err)
			return
		}
		for {
			msg, err := backend.Receive()
			if err != nil {
				return
			}
			switch m := msg.(type) {
			case *pgproto3.Terminate:
				return
			case *pgproto3.Query:
				reply(m.String, backend)
				backend.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
				if err := backend.Flush(); err != nil {
					t.Error(err)
					return
				}
			default:
				t.Errorf("unexpected message %T", msg)
				return
			}
		}
	}()
	cfg, err := pgxpool.ParseConfig("postgres://test@" + listener.Addr().String() + "/test?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol
	cfg.MaxConns = 1
	cfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		conn.TypeMap().RegisterDefaultPgType(State{}, "jsonb")
		conn.TypeMap().RegisterDefaultPgType(Request{}, "jsonb")
		return nil
	}
	db, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close(); listener.Close(); <-done })
	return Store{DB: db, Metrics: NewStoreMetrics()}
}

func assertCounter(t *testing.T, reg *prometheus.Registry, name, label, value string, want float64) {
	t.Helper()
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range families {
		if f.GetName() != name {
			continue
		}
		for _, m := range f.Metric {
			for _, l := range m.Label {
				if l.GetName() == label && l.GetValue() == value {
					if m.GetCounter().GetValue() != want {
						t.Fatalf("%s %s=%v want %v", name, value, m.GetCounter().GetValue(), want)
					}
					return
				}
			}
		}
	}
	t.Fatalf("missing %s{%s=%s}", name, label, value)
}

func TestFencingMetrics(t *testing.T) {
	var outcome atomic.Value
	outcome.Store("zero")
	store := metricStore(t, func(query string, b *pgproto3.Backend) {
		q := strings.ToUpper(strings.TrimSpace(query))
		if strings.HasPrefix(q, "SELECT") || strings.HasPrefix(q, "UPDATE") {
			if outcome.Load() == "error" {
				b.Send(&pgproto3.ErrorResponse{Severity: "ERROR", Code: "XX000", Message: "test error"})
				return
			}
			tag := "UPDATE 0"
			if strings.HasPrefix(q, "SELECT") {
				tag = "SELECT 0"
			} else if outcome.Load() == "success" {
				tag = "UPDATE 1"
			}
			b.Send(&pgproto3.CommandComplete{CommandTag: []byte(tag)})
			return
		}
		b.Send(&pgproto3.CommandComplete{CommandTag: []byte(q)})
	})
	reg := prometheus.NewRegistry()
	store.Metrics.RegisterMetrics(reg)
	ctx := context.Background()
	task := Task{ID: "task", Worker: "worker"}
	for _, op := range []string{"advance", "wait", "finish", "retry", "resume"} {
		switch op {
		case "advance":
			ok, err := store.Advance(ctx, task, State{})
			if ok || err != nil {
				t.Fatalf("%v %v", ok, err)
			}
		case "wait":
			ok, err := store.Wait(ctx, task, Request{})
			if ok || err != nil {
				t.Fatalf("%v %v", ok, err)
			}
		case "finish":
			ok, err := store.Finish(ctx, task, false, false, "")
			if ok || err != nil {
				t.Fatalf("%v %v", ok, err)
			}
		case "retry":
			if err := store.Retry(ctx, task, "retry"); err != nil {
				t.Fatal(err)
			}
		case "resume":
			task, err := store.Resume(ctx, Reply{}, "worker")
			if task != nil || err != nil {
				t.Fatalf("%v %v", task, err)
			}
		}
		assertCounter(t, reg, "evohelix_scheduler_fencing_rejected_total", "op", op, 1)
	}
	// A copied Store retains the same collectors; errors and successful CAS do not increment.
	copied := store
	outcome.Store("success")
	if ok, err := copied.Advance(ctx, task, State{}); !ok || err != nil {
		t.Fatalf("%v %v", ok, err)
	}
	outcome.Store("error")
	if _, err := copied.Advance(ctx, task, State{}); err == nil {
		t.Fatal("expected error")
	}
	assertCounter(t, reg, "evohelix_scheduler_fencing_rejected_total", "op", "advance", 1)
	outcome.Store("zero")
	copied.Metrics = nil
	if _, err := copied.Advance(ctx, task, State{}); err != nil {
		t.Fatal(err)
	}
}

func TestLeaseReclaimMetrics(t *testing.T) {
	for _, tc := range []struct {
		reason, status, worker string
		renew, commitError     bool
	}{
		{"dead_worker", TaskRunning, "dead", false, false},
		{"step_timeout", TaskRunning, "", false, false},
		{"wait_timeout", TaskWaitingLLM, "", false, false},
		{"", TaskWaitingLLM, "", true, false},
		{"", TaskRunning, "", false, true},
	} {
		t.Run(tc.status+tc.reason, func(t *testing.T) {
			selected := false
			store := metricStore(t, func(query string, b *pgproto3.Backend) {
				q := strings.ToUpper(strings.TrimSpace(query))
				switch {
				case strings.HasPrefix(q, "SELECT"):
					if !selected {
						selected = true
						values := []string{"task", "job", "case", "stable", "worker", "1", "0", "0", "{}", "{}", tc.status}
						fields := make([]pgproto3.FieldDescription, len(values))
						row := make([][]byte, len(values))
						for i, v := range values {
							fields[i] = pgproto3.FieldDescription{Name: []byte("col"), DataTypeOID: 25, DataTypeSize: -1}
							if i >= 5 && i <= 7 {
								fields[i].DataTypeOID = 20
							}
							if i == 8 || i == 9 {
								fields[i].DataTypeOID = 3802
							}
							row[i] = []byte(v)
						}
						b.Send(&pgproto3.RowDescription{Fields: fields})
						b.Send(&pgproto3.DataRow{Values: row})
					}
					b.Send(&pgproto3.CommandComplete{CommandTag: []byte("SELECT 0")})
				case strings.HasPrefix(q, "UPDATE"):
					tag := "UPDATE 1"
					if strings.Contains(q, "WAIT_DEADLINE > NOW()") && !tc.renew {
						tag = "UPDATE 0"
					}
					b.Send(&pgproto3.CommandComplete{CommandTag: []byte(tag)})
				case q == "COMMIT" && tc.commitError:
					b.Send(&pgproto3.ErrorResponse{Severity: "ERROR", Code: "XX000", Message: "commit failed"})
				default:
					b.Send(&pgproto3.CommandComplete{CommandTag: []byte(q)})
				}
			})
			reg := prometheus.NewRegistry()
			store.Metrics.RegisterMetrics(reg)
			err := store.recover(context.Background(), tc.worker)
			if (err != nil) != tc.commitError {
				t.Fatalf("err=%v", err)
			}
			if tc.reason != "" {
				assertCounter(t, reg, "evohelix_scheduler_lease_reclaimed_total", "reason", tc.reason, 1)
			} else {
				families, err := reg.Gather()
				if err != nil {
					t.Fatal(err)
				}
				for _, f := range families {
					if f.GetName() == "evohelix_scheduler_lease_reclaimed_total" {
						t.Fatalf("unexpected reclaim: %v", f)
					}
				}
			}
		})
	}
}
