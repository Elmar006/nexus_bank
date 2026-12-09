package redisrepo

import (
	"context"
	"crypto/rand"
	"os"
	"testing"
	"time"

	"github.com/Elmar006/nexus-bank/services/ledger/internal/worker"
)

func TestPublishRealRedis(t *testing.T) {
	url := os.Getenv("REDIS_TEST_URL")

	if url == "" {
		t.Skip("REDIS_TEST_URL is not configured")
	}

	cfg := DefaultConfig(url)

	cfg.AllowPlaintext = true

	publisher, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		_ = publisher.Close()
	})

	ctx, cancel := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)
	defer cancel()

	if err := publisher.Ping(ctx); err != nil {
		t.Fatal(err)
	}

	events := make([]worker.Event, 3)

	for i := range events {
		if _, err := rand.Read(
			events[i].ID[:],
		); err != nil {
			t.Fatal(err)
		}

		events[i].ID[6] =
			(events[i].ID[6] & 0x0f) | 0x40

		events[i].ID[8] =
			(events[i].ID[8] & 0x3f) | 0x80

		events[i].Payload = []byte(
			`{"integration_test":true}`,
		)

		events[i].LeaseToken = 1
	}

	// Deliberately oversized event.
	events[2].Payload = make(
		[]byte,
		worker.MaxEventBytes+1,
	)

	results := make(
		[]worker.PublishStatus,
		len(events),
	)

	attempted, err := publisher.Publish(
		ctx,
		events,
		results,
	)

	if err != nil {
		t.Fatal(err)
	}

	if attempted != 2 {
		t.Fatalf(
			"expected 2 commands, got %d",
			attempted,
		)
	}

	if results[0] != worker.PublishConfirmed ||
		results[1] != worker.PublishConfirmed ||
		results[2] != worker.PublishInvalid {
		t.Fatalf("unexpected outcomes: %v", results)
	}

	messages, err := publisher.client.XRevRangeN(
		ctx,
		StreamName,
		"+",
		"-",
		64,
	).Result()

	if err != nil {
		t.Fatal(err)
	}

	for i := 0; i < 2; i++ {
		expectedID := uuidString(events[i].ID)

		found := false

		for _, message := range messages {
			if message.Values["event_id"] != expectedID {
				continue
			}

			if message.Values["payload"] !=
				string(events[i].Payload) {
				t.Fatal("event payload changed")
			}

			found = true

			break
		}

		if !found {
			t.Fatal("published event not found in stream")
		}
	}
}
