package nostr

import (
	"context"
	"errors"
	"testing"
)

func TestRelayConsumesAuthChallengeOnce(t *testing.T) {
	ctx := t.Context()
	relay := NewRelay(ctx, "wss://example.com", RelayOptions{})
	firstErr := errors.New("first signing attempt failed")
	manualErr := errors.New("manual signing attempt failed")
	autoSign := func(_ context.Context, event *Event) error {
		if event.Tags.FindWithValue("challenge", "first") == nil {
			t.Errorf("unexpected automatic challenge tags: %v", event.Tags)
		}
		return firstErr
	}

	if err := relay.autoAuth(ctx, autoSign); !errors.Is(err, ErrNoChallenge) {
		t.Fatalf("automatic AUTH without a challenge returned %v", err)
	}
	relay.handleMessage(`["AUTH","first"]`)
	if err := relay.autoAuth(ctx, autoSign); !errors.Is(err, firstErr) {
		t.Fatalf("automatic AUTH returned %v", err)
	}
	manualSign := func(_ context.Context, event *Event) error {
		if event.Tags.FindWithValue("challenge", "second") == nil {
			t.Errorf("unexpected manual challenge tags: %v", event.Tags)
		}
		return manualErr
	}
	if err := relay.Auth(ctx, manualSign); !errors.Is(err, ErrNoChallenge) {
		t.Fatalf("manual AUTH reused a consumed challenge: %v", err)
	}
	relay.handleMessage(`["AUTH","second"]`)
	if err := relay.Auth(ctx, manualSign); !errors.Is(err, manualErr) {
		t.Fatalf("manual AUTH returned %v", err)
	}
	if err := relay.autoAuth(ctx, manualSign); !errors.Is(err, firstErr) {
		t.Fatalf("automatic AUTH lost its cached result: %v", err)
	}
}

func TestRelayAutoAuthRecognizesSuccessfulManualAuth(t *testing.T) {
	ctx := t.Context()
	relay := NewRelay(ctx, "wss://example.com", RelayOptions{})
	relay.handleMessage(`["AUTH","first"]`)
	secret := Generate()
	relay.writeQueue = make(chan writeRequest)
	go func() {
		select {
		case write := <-relay.writeQueue:
			close(write.answer)
			envelope, err := ParseMessage(string(write.msg))
			auth, ok := envelope.(*AuthEnvelope)
			if err != nil || !ok {
				t.Errorf("expected an AUTH event, got %s: %v", write.msg, err)
				return
			}
			reply, _ := (OKEnvelope{EventID: auth.Event.ID, OK: true}).MarshalJSON()
			relay.handleMessage(string(reply))
		case <-ctx.Done():
		}
	}()

	if err := relay.Auth(ctx, func(_ context.Context, event *Event) error {
		return event.Sign(secret)
	}); err != nil {
		t.Fatal(err)
	}
	if err := relay.autoAuth(ctx, func(_ context.Context, _ *Event) error {
		t.Error("already authenticated, signer must not run")
		return nil
	}); err != nil {
		t.Fatalf("automatic AUTH returned %v after successful manual AUTH", err)
	}
}
