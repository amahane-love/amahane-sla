package bridge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/amahane-love/amahane-sla/internal/prober"
	"github.com/amahane-love/amahane-sla/internal/proto"
	"github.com/amahane-love/amahane-sla/internal/store"
)

type OriginClient struct {
	nodesURL     string
	statusURL    string
	probeID      string
	secret       []byte
	project      string
	allowPrivate bool
	client       *http.Client
}

func NewOriginClient(statusURL string, project ...string) *OriginClient {
	proj := ""
	if len(project) > 0 {
		proj = project[0]
	}
	return NewRosterClient("", statusURL, "", nil, proj, false)
}

func NewRosterClient(nodesURL, statusURL, probeID string, secret []byte, project string, allowPrivate bool) *OriginClient {
	proj := strings.TrimSpace(project)
	if proj == "" {
		proj = "cloud"
	}
	nodesURL = strings.TrimSpace(nodesURL)
	// Only the operator-configured nodesURL and statusURL are trusted origin endpoints.
	client := &http.Client{
		Timeout:       6 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return &OriginClient{
		nodesURL:     nodesURL,
		statusURL:    strings.TrimSpace(statusURL),
		probeID:      probeID,
		secret:       append([]byte(nil), secret...),
		project:      proj,
		allowPrivate: allowPrivate,
		client:       client,
	}
}

type remoteRosterPayload struct {
	Nodes []struct {
		ComponentID string `json:"componentId"`
		NodeCode    string `json:"nodeCode"`
		Name        string `json:"name"`
		NodeState   string `json:"nodeState"`
		Capacity    string `json:"capacity"`
		Country     string `json:"country"`
		WingsHold   bool   `json:"wingsHold"`
		Configured  bool   `json:"configured"`
		WingsURL    string `json:"wingsUrl"`
	} `json:"nodes"`
}

type remoteStatusPayload struct {
	Components []struct {
		ID        string     `json:"id"`
		Kind      string     `json:"kind"`
		Name      string     `json:"name"`
		NodeCode  string     `json:"nodeCode"`
		NodeState string     `json:"nodeState"`
		Capacity  string     `json:"capacity"`
		Country   string     `json:"country"`
		Status    string     `json:"status"`
		Reason    string     `json:"statusReason"`
		CheckedAt *time.Time `json:"checkedAt"`
	} `json:"components"`
}

// PollNodes pulls node roster, capacity, maintenance, and Wings states from the origin API.
// If the origin API is offline, it returns an error without erasing previously cached nodes.
func (c *OriginClient) PollNodes(ctx context.Context) ([]store.BridgeNode, error) {
	if c.nodesURL != "" {
		return c.pollRoster(ctx)
	}
	if c.statusURL == "" {
		return nil, nil
	}
	var payload remoteStatusPayload
	if err := c.fetchJSON(ctx, c.statusURL, false, &payload); err != nil {
		return nil, err
	}
	if payload.Components == nil {
		return nil, fmt.Errorf("origin status missing components array")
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
			Country:        strings.ToUpper(strings.TrimSpace(comp.Country)),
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

const maxRosterNodes = 256

func (c *OriginClient) pollRoster(ctx context.Context) ([]store.BridgeNode, error) {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	var payload remoteRosterPayload
	if err := c.fetchJSON(ctx, c.nodesURL, true, &payload); err != nil {
		return nil, err
	}
	if payload.Nodes == nil {
		return nil, fmt.Errorf("origin roster missing nodes array")
	}
	if len(payload.Nodes) > maxRosterNodes {
		return nil, fmt.Errorf("origin roster exceeds %d nodes", maxRosterNodes)
	}
	nodes := make([]store.BridgeNode, 0, len(payload.Nodes))
	for _, comp := range payload.Nodes {
		code := strings.TrimSpace(comp.NodeCode)
		if code == "" {
			code = strings.TrimSpace(comp.Name)
		}
		id := strings.TrimSpace(comp.ComponentID)
		if id == "" {
			if code == "" {
				return nil, fmt.Errorf("origin roster node missing componentId and nodeCode")
			}
			id = "node:" + code
		}
		n := store.BridgeNode{
			ComponentID:    id,
			Project:        c.project,
			Country:        strings.ToUpper(strings.TrimSpace(comp.Country)),
			Name:           comp.Name,
			NodeCode:       code,
			OperatorStatus: strings.TrimSpace(comp.NodeState),
			CapacityState:  comp.Capacity,
			WingsHold:      comp.WingsHold,
			ProbeType:      "bridge",
		}
		if wingsURL := strings.TrimSpace(comp.WingsURL); comp.Configured && wingsURL != "" {
			if healthURL := buildHealthURL(ctx, wingsURL, c.allowPrivate); healthURL != "" {
				n.ProbeType = "http"
				n.ProbeURL = healthURL
				n.IntervalSec = 60
				n.Configured = true
			}
		}
		nodes = append(nodes, n)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return nodes, nil
}

func buildHealthURL(ctx context.Context, raw string, allowPrivate bool) string {
	if prober.ValidateTargetURLContext(ctx, raw, true) != nil {
		return ""
	}
	u, err := url.Parse(raw)
	if err != nil {
		return ""
	}
	if u.RawPath != "" {
		u.RawPath = strings.TrimRight(u.EscapedPath(), "/") + "/health"
	}
	u.Path = strings.TrimRight(u.Path, "/") + "/health"
	healthURL := u.String()
	if prober.ValidateTargetURLContext(ctx, healthURL, allowPrivate) != nil {
		return ""
	}
	return healthURL
}

func (c *OriginClient) fetchJSON(ctx context.Context, endpoint string, roster bool, payload any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return errors.New("invalid origin request")
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", "amahane-sla-bridge/1.0")
	if roster {
		ts := strconv.FormatInt(time.Now().Unix(), 10)
		req.Header.Set(proto.HeaderProbeID, c.probeID)
		req.Header.Set(proto.HeaderTimestamp, ts)
		req.Header.Set(proto.HeaderSignature, proto.SignPayload(c.secret, ts, []byte("origin-nodes")))
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return safeOriginError(ctx, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("origin returned HTTP %d", resp.StatusCode)
	}
	const maxBody = 2 << 20
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBody+1))
	if err != nil {
		return safeOriginError(ctx, err)
	}
	if len(body) > maxBody {
		return fmt.Errorf("origin response too large")
	}
	if err := json.Unmarshal(body, payload); err != nil {
		return errors.New("invalid origin JSON response")
	}
	return nil
}

// Transport and parse errors can embed full endpoints, including query values.
func safeOriginError(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	var timeout net.Error
	if errors.As(err, &timeout) && timeout.Timeout() {
		return errors.New("origin request timed out")
	}
	return errors.New("origin request failed")
}
