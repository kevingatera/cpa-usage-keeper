package poller_test

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"cpa-usage-keeper/internal/config"
	"cpa-usage-keeper/internal/entities"
	"cpa-usage-keeper/internal/poller"
	"cpa-usage-keeper/internal/repository"
)

func TestRedisIngestRunnerStoresBatchInHandAtShutdown(t *testing.T) {
	db, err := repository.OpenDatabase(config.Config{SQLitePath: filepath.Join(t.TempDir(), "app.db")})
	if err != nil {
		t.Fatalf("OpenDatabase returned error: %v", err)
	}
	subscription := &blockingSubscription{messages: make(chan string)}
	runner := poller.NewRedisIngestRunner(
		fakeSubscribeSource{sub: subscription},
		&fakePullSource{},
		&fakePullSource{},
		poller.NewRedisInboxWriter(db),
		poller.RedisIngestRunnerConfig{IdleInterval: time.Millisecond, BatchSize: 10},
	)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- runner.Run(ctx) }()

	// The send returns once the runner has the message; its batch window is still open.
	subscription.messages <- `{"request_id":"in-hand"}`
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run returned error: %v", err)
	}

	var rows []entities.RedisUsageInbox
	if err := db.Find(&rows).Error; err != nil {
		t.Fatalf("read inbox: %v", err)
	}
	if len(rows) != 1 || rows[0].RawMessage != `{"request_id":"in-hand"}` {
		t.Fatalf("expected the received message in the inbox, got %+v", rows)
	}
}
