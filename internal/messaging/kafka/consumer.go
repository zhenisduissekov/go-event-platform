package kafka

import (
	"context"
	"errors"
	"fmt"

	"github.com/twmb/franz-go/pkg/kgo"
)

// Consumer is a consumer-group client with manual offset commits, so offsets are
// only committed after a durable processing decision (PLAN.md §10, at-least-once).
type Consumer struct {
	cl *kgo.Client
}

// NewConsumer joins the given group and subscribes to topics.
func NewConsumer(brokers []string, group string, topics ...string) (*Consumer, error) {
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topics...),
		kgo.DisableAutoCommit(),
		kgo.AllowAutoTopicCreation(),
	)
	if err != nil {
		return nil, fmt.Errorf("new consumer: %w", err)
	}
	return &Consumer{cl: cl}, nil
}

// RecordHandler processes a single record. Returning an error aborts the batch
// without committing the failed record's offset (it will be redelivered).
type RecordHandler func(ctx context.Context, rec *kgo.Record) error

// Poll fetches one batch and invokes handler for each record, committing each
// record's offset after handler returns nil. It returns when ctx is cancelled.
func (c *Consumer) Poll(ctx context.Context, handler RecordHandler) error {
	fetches := c.cl.PollFetches(ctx)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if errs := fetches.Errors(); len(errs) > 0 {
		// Surface the first non-context error.
		for _, e := range errs {
			if !errors.Is(e.Err, context.Canceled) {
				return fmt.Errorf("fetch error topic=%s partition=%d: %w", e.Topic, e.Partition, e.Err)
			}
		}
		return ctx.Err()
	}

	iter := fetches.RecordIter()
	for !iter.Done() {
		rec := iter.Next()
		if err := handler(ctx, rec); err != nil {
			return err
		}
		if err := c.cl.CommitRecords(ctx, rec); err != nil {
			return fmt.Errorf("commit offset: %w", err)
		}
	}
	return nil
}

// Ping checks broker connectivity.
func (c *Consumer) Ping(ctx context.Context) error { return c.cl.Ping(ctx) }

// Close leaves the group and closes the client.
func (c *Consumer) Close() { c.cl.Close() }
