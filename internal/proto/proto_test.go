package proto

import (
	"testing"
	"time"
)

func TestSignAndVerifyRequest(t *testing.T) {
	secret := []byte("0123456789abcdef0123456789abcdef")
	now := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	ts := "1797163200" // 2026-12-13T12:00:00Z
	if got := now.Unix(); got != 1797163200 {
		ts = time.Unix(got, 0).UTC().Format("1797163200")
		t.Fatalf("unexpected unix ts: %d", got)
	}
	body := []byte(`{"hello":"world"}`)
	sig := SignPayload(secret, ts, body)

	if err := VerifyRequest(secret, ts, sig, body, now, 2*time.Minute); err != nil {
		t.Fatalf("expected valid signature, got: %v", err)
	}
	if err := VerifyRequest(secret, ts, sig, []byte(`{"hello":"tampered"}`), now, 2*time.Minute); err == nil {
		t.Fatal("expected tampered body to fail verification")
	}
	if err := VerifyRequest(secret, ts, sig, body, now.Add(3*time.Minute), 2*time.Minute); err == nil {
		t.Fatal("expected skewed timestamp to fail verification")
	}
	if err := VerifyRequest(nil, ts, sig, body, now, 2*time.Minute); err == nil {
		t.Fatal("expected empty secret to fail")
	}
}
