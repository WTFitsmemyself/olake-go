package kafka

import (
	"context"
	"fmt"
	"testing"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// newIdleClient returns a client without reachable brokers. It never talks to a
// broker; the test only observes its lifecycle, since Close cancels Context.
func newIdleClient(t *testing.T) *kgo.Client {
	t.Helper()

	client, err := kgo.NewClient(kgo.SeedBrokers("127.0.0.1:1"))
	if err != nil {
		t.Fatalf("create kafka client: %v", err)
	}
	t.Cleanup(client.Close)

	return client
}

func TestRemoveExistingConsumersClosesReadersWhenGroupCannotBeDescribed(t *testing.T) {
	adminClient := newIdleClient(t)
	readerClients := []*kgo.Client{newIdleClient(t), newIdleClient(t)}

	manager := NewReaderManager(ReaderConfig{
		ConsumerGroupID: "olake-test-group",
		AdminClient:     kadm.NewClient(adminClient),
	})
	for i, readerClient := range readerClients {
		manager.readers = append(manager.readers, &kafkaReader{
			id:       fmt.Sprintf("reader-%d", i),
			clientID: fmt.Sprintf("olake-olake-test-group-reader-%d", i),
			reader:   readerClient,
		})
	}

	// A cancelled context fails the group describe, which is one of the paths
	// that used to return before the readers were closed.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := manager.RemoveExistingConsumers(ctx, adminClient); err == nil {
		t.Fatal("expected RemoveExistingConsumers to fail when the group cannot be described")
	}

	for i, readerClient := range readerClients {
		select {
		case <-readerClient.Context().Done():
		default:
			t.Errorf("reader %d was left open after RemoveExistingConsumers returned an error", i)
		}
	}
}
