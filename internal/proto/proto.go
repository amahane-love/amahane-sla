package proto

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"time"
)

const (
	HeaderProbeID   = "X-Amahane-Probe-ID"
	HeaderTimestamp = "X-Amahane-Timestamp"
	HeaderSignature = "X-Amahane-Signature"
)

type TargetSpec struct {
	ComponentID string `json:"componentId"`
	Project     string `json:"project,omitempty"`
	Kind        string `json:"kind"` // service | node
	Name        string `json:"name"`
	NodeCode    string `json:"nodeCode,omitempty"`
	NodeState   string `json:"nodeState,omitempty"`
	Capacity    string `json:"capacity,omitempty"`
	ProbeType   string `json:"probeType"` // http | tcp
	URL         string `json:"url"`
	Address     string `json:"address,omitempty"`
	IntervalSec int    `json:"intervalSec"`
	PhaseSec    int    `json:"phaseSec"`
}

type Sample struct {
	ComponentID string    `json:"componentId"`
	Kind        string    `json:"kind"`
	Source      string    `json:"source"` // service | wings
	SlotAt      time.Time `json:"slotAt"`
	ObservedAt  time.Time `json:"observedAt"`
	IntervalSec int       `json:"intervalSec"`
	PhaseSec    int       `json:"phaseSec"`
	Reachable   bool      `json:"reachable"`
	LatencyMs   int       `json:"latencyMs"`
	HTTPStatus  int       `json:"httpStatus,omitempty"`
	ErrorCode   string    `json:"errorCode,omitempty"`
	TLSValid    *bool     `json:"tlsValid,omitempty"`
	TLSDaysLeft *int      `json:"tlsDaysLeft,omitempty"`
}

type ProbeReport struct {
	ProbeID string    `json:"probeId"`
	Region  string    `json:"region"`
	SentAt  time.Time `json:"sentAt"`
	Samples []Sample  `json:"samples"`
}

type PeerSummary struct {
	ProbeID    string     `json:"probeId"`
	Region     string     `json:"region"`
	Role       string     `json:"role"`
	Status     string     `json:"status"` // ok | degraded | down
	LastSeenAt *time.Time `json:"lastSeenAt,omitempty"`
	LatencyMs  int        `json:"latencyMs,omitempty"`
	Self       bool       `json:"self,omitempty"`
}

type QuorumMeta struct {
	ObserverCount int           `json:"observerCount"`
	HealthyCount  int           `json:"healthyCount"`
	Mode          string        `json:"mode"` // quorum | fallback_single
	Observers     []PeerSummary `json:"observers"`
}

type SyncRecord struct {
	Seq         int64     `json:"seq"`
	EventID     string    `json:"eventId"`
	Kind        string    `json:"kind"` // sample | target | incident
	ComponentID string    `json:"componentId"`
	ProbeID     string    `json:"probeId,omitempty"`
	PayloadJSON string    `json:"payloadJson"`
	CreatedAt   time.Time `json:"createdAt"`
}

type SyncResponse struct {
	PeerID     string       `json:"peerId"`
	Region     string       `json:"region"`
	ServerTime time.Time    `json:"serverTime"`
	NextCursor int64        `json:"nextCursor"`
	Records    []SyncRecord `json:"records"`
}

type HeartbeatResponse struct {
	OK         bool      `json:"ok"`
	HubID      string    `json:"hubId"`
	Region     string    `json:"region"`
	ServerTime time.Time `json:"serverTime"`
}

// SignPayload signs timestamp + "." + body with HMAC-SHA256.
func SignPayload(secret []byte, timestamp string, body []byte) string {
	mac := hmac.New(sha256.New, secret)
	mac.Write([]byte(timestamp))
	mac.Write([]byte("."))
	mac.Write(body)
	return hex.EncodeToString(mac.Sum(nil))
}

// VerifyRequest checks timestamp skew and constant-time HMAC signature.
func VerifyRequest(secret []byte, timestamp, signature string, body []byte, now time.Time, maxSkew time.Duration) error {
	if len(secret) == 0 {
		return fmt.Errorf("empty hmac secret")
	}
	ts, err := strconv.ParseInt(strings.TrimSpace(timestamp), 10, 64)
	if err != nil {
		return fmt.Errorf("invalid timestamp")
	}
	t := time.Unix(ts, 0).UTC()
	diff := now.UTC().Sub(t)
	if diff < 0 {
		diff = -diff
	}
	if diff > maxSkew {
		return fmt.Errorf("timestamp skew %s exceeds %s", diff, maxSkew)
	}
	expected := SignPayload(secret, strings.TrimSpace(timestamp), body)
	if !hmac.Equal([]byte(expected), []byte(strings.ToLower(strings.TrimSpace(signature)))) {
		return fmt.Errorf("invalid signature")
	}
	return nil
}
