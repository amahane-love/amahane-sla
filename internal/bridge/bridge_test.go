package bridge

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestPollNodesParsesRosterAndErrors(t *testing.T) {
	failMode := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if failMode {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"components": [
				{"id":"site","kind":"service","name":"Cloud site","status":"ok"},
				{"kind":"node","name":"eu-01","nodeCode":"eu-01","nodeState":"active","capacity":"open","status":"ok","checkedAt":"2026-12-13T12:00:00Z"},
				{"kind":"node","name":"eu-02","nodeCode":"eu-02","nodeState":"active","capacity":"full","status":"degraded","statusReason":"wings_hold","checkedAt":"2026-12-13T12:00:00Z"},
				{"kind":"node","name":"eu-03","nodeCode":"eu-03","nodeState":"maintenance","status":"maintenance"}
			]
		}`))
	}))
	defer srv.Close()

	client := NewOriginClient(srv.URL, "cloud")
	nodes, err := client.PollNodes(context.Background())
	if err != nil {
		t.Fatalf("PollNodes failed: %v", err)
	}
	if len(nodes) != 3 {
		t.Fatalf("expected 3 nodes, got %d", len(nodes))
	}
	if nodes[0].ComponentID != "node:eu-01" || nodes[0].CapacityState != "open" || nodes[0].Reachable == nil || !*nodes[0].Reachable {
		t.Fatalf("unexpected node[0]: %+v", nodes[0])
	}
	if !nodes[1].WingsHold || nodes[1].CapacityState != "full" {
		t.Fatalf("unexpected node[1]: %+v", nodes[1])
	}
	if nodes[2].OperatorStatus != "maintenance" || nodes[2].Reachable != nil {
		t.Fatalf("unexpected node[2]: %+v", nodes[2])
	}

	failMode = true
	if _, err := client.PollNodes(context.Background()); err == nil {
		t.Fatal("expected error when origin returns 503")
	}
}
