package bridge

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/amahane-love/amahane-sla/internal/store"
)

type OriginClient struct {
	statusURL string
	project   string
	client    *http.Client
}

func NewOriginClient(statusURL string, project ...string) *OriginClient {
	proj := "cloud"
	if len(project) > 0 && strings.TrimSpace(project[0]) != "" {
		proj = strings.TrimSpace(project[0])
	}
	return &OriginClient{
		statusURL: strings.TrimSpace(statusURL),
		project:   proj,
		client:    &http.Client{Timeout: 6 * time.Second},
	}
}

type remoteStatusPayload struct {
	Components []struct {
		ID        string     `json:"id"`
		Kind      string     `json:"kind"`
		Name      string     `json:"name"`
		NodeCode  string     `json:"nodeCode"`
		NodeState string     `json:"nodeState"`
		Capacity  string     `json:"capacity"`
		Status    string     `json:"status"`
		Reason    string     `json:"statusReason"`
		CheckedAt *time.Time `json:"checkedAt"`
	} `json:"components"`
}

// PollNodes pulls node roster, capacity, maintenance, and Wings states from the origin API.
// If the origin API is offline, it returns an error without erasing previously cached nodes.
func (c *OriginClient) PollNodes(ctx context.Context) ([]store.BridgeNode, error) {
	if c.statusURL == "" {
		return nil, nil
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.statusURL, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", "amahane-sla-bridge/1.0")
	resp, err := c.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("origin status HTTP %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	if err != nil {
		return nil, err
	}
	var payload remoteStatusPayload
	if err := json.Unmarshal(body, &payload); err != nil {
		return nil, err
	}

	var nodes []store.BridgeNode
	for _, comp := range payload.Components {
		if comp.Kind != "node" {
			continue
		}
		code := strings.TrimSpace(comp.NodeCode)
		if code == "" {
			code = strings.TrimSpace(comp.Name)
		}
		id := "node:" + code
		opStatus := strings.TrimSpace(comp.NodeState)
		if opStatus == "" {
			opStatus = "active"
		}
		if comp.Status == "maintenance" {
			opStatus = "maintenance"
		}
		var reachable *bool
		var errCode string
		switch comp.Status {
		case "ok", "degraded":
			v := true
			reachable = &v
			if comp.Status == "degraded" {
				errCode = comp.Reason
			}
		case "down":
			v := false
			reachable = &v
			errCode = comp.Reason
		}
		nodes = append(nodes, store.BridgeNode{
			ComponentID:    id,
			Project:        c.project,
			Name:           comp.Name,
			NodeCode:       code,
			OperatorStatus: opStatus,
			CapacityState:  comp.Capacity,
			WingsHold:      comp.Reason == "wings_hold",
			Configured:     comp.Reason != "unconfigured",
			LastCheckedAt:  comp.CheckedAt,
			Reachable:      reachable,
			ErrorCode:      errCode,
		})
	}
	return nodes, nil
}
