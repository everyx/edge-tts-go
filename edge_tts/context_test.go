package edge_tts

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestStreamContextAlreadyCanceled(t *testing.T) {
	c, err := NewCommunicate("hello", SetVoice("zh-CN-YunxiNeural"))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	start := time.Now()
	_, err = c.StreamContext(ctx)
	if err == nil {
		t.Fatal("expected error from canceled context")
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if time.Since(start) > time.Second {
		t.Fatalf("canceled context should fail fast, took %v", time.Since(start))
	}
}

func TestHandshakeErrorUnwrap(t *testing.T) {
	inner := errors.New("websocket: bad handshake")
	err := &HandshakeError{StatusCode: 403, Err: inner}
	if !errors.Is(err, inner) {
		t.Fatal("HandshakeError should unwrap to inner error")
	}
	if err.StatusCode != 403 {
		t.Fatalf("unexpected status code %d", err.StatusCode)
	}
}

func TestTimestampRace(t *testing.T) {
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			for j := 0; j < 1000; j++ {
				AdjustClockSkew(0.001)
			}
		}()
		go func() {
			defer wg.Done()
			for j := 0; j < 1000; j++ {
				_ = GetUnixTimestamp()
			}
		}()
	}
	wg.Wait()
	AdjustClockSkew(-8 * 1000 * 0.001)
}

func TestStreamContextToAlreadyCanceled(t *testing.T) {
	c, err := NewCommunicate("hello", SetVoice("zh-CN-YunxiNeural"))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	var buf bytes.Buffer
	err = c.StreamContextTo(ctx, &buf)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if buf.Len() != 0 {
		t.Fatalf("expected no audio, got %d bytes", buf.Len())
	}
}
