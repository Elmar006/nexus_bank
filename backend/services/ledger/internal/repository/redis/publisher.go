package redisrepo

import (
	"context"
	"encoding/hex"
	"errors"

	"github.com/redis/go-redis/v9"

	"github.com/Elmar006/nexus-bank/services/ledger/internal/worker"
)

var (
	errInvalidBatch = errors.New(
		"redis: invalid publication batch",
	)

	errUnconfirmedPipeline = errors.New(
		"redis: unconfirmed pipeline result",
	)
)

func uuidString(id worker.EventID) string {
	var out [36]byte

	hex.Encode(out[0:8], id[0:4])
	out[8] = '-'

	hex.Encode(out[9:13], id[4:6])
	out[13] = '-'

	hex.Encode(out[14:18], id[6:8])
	out[18] = '-'

	hex.Encode(out[19:23], id[8:10])
	out[23] = '-'

	hex.Encode(out[24:36], id[10:16])

	return string(out[:])
}

func validEvent(e *worker.Event) bool {
	return e.ID != (worker.EventID{}) &&
		e.LeaseToken > 0 &&
		len(e.Payload) > 0 &&
		len(e.Payload) <= worker.MaxEventBytes
}

// The stream name, field names and UUID have fixed bounded sizes.
//
// The payload is the dominant variable-size component.
// The fixed overhead allowance is deliberately conservative.
func estimatedCommandBytes(e *worker.Event) int {
	return len(e.Payload) + maxCommandOverhead
}

// Publish uses bounded, explicit Redis pipelines.
//
// A pipeline is NOT a transaction.
// Some XADD commands may succeed before a later command fails.
//
// The caller owns the result slice and must not access it
// concurrently while Publish is executing.
func (p *Publisher) Publish(
	ctx context.Context,
	events []worker.Event,
	results []worker.PublishStatus,
) (int, error) {
	if len(events) != len(results) ||
		len(events) > worker.MaxBatch {
		return 0, errInvalidBatch
	}

	for i := range results {
		results[i] = worker.PublishNotAttempted
	}

	if len(events) == 0 {
		return 0, nil
	}

	// Bounded temporary arrays rather than growing slices.
	var (
		commands [worker.MaxBatch]*redis.StringCmd
		indices  [worker.MaxBatch]int
	)

	attempted := 0
	next := 0

	for next < len(events) {
		if err := ctx.Err(); err != nil {
			return attempted, err
		}

		pipeline := p.client.Pipeline()

		count := 0
		usedBytes := 0

		// ====================================================
		// BUILD BYTE-BOUNDED PIPELINE
		// ====================================================

		for next < len(events) {
			event := &events[next]

			if !validEvent(event) {
				results[next] = worker.PublishInvalid

				next++

				continue
			}

			cost := estimatedCommandBytes(event)

			if count > 0 &&
				usedBytes+cost > p.maxPipelineBytes {
				break
			}

			cmd := pipeline.XAdd(
				ctx,

				&redis.XAddArgs{
					Stream: StreamName,

					// Redis generates its own monotonically
					// increasing transport ID.
					ID: "*",

					MaxLen: p.maxStreamLen,
					Approx: p.maxStreamLen > 0,

					Values: []any{
						"event_id",
						uuidString(event.ID),

						"payload",
						event.Payload,
					},
				},
			)

			commands[count] = cmd
			indices[count] = next

			count++
			next++

			usedBytes += cost
		}

		if count == 0 {
			continue
		}

		// ====================================================
		// SINGLE PIPELINE EXECUTION
		// ====================================================

		attempted += count

		_, pipelineErr := pipeline.Exec(ctx)

		unconfirmed := false

		// ====================================================
		// INDIVIDUAL OUTCOME CLASSIFICATION
		// ====================================================

		for i := 0; i < count; i++ {
			cmd := commands[i]
			index := indices[i]

			// A nil error alone is insufficient.
			// Require the actual XADD reply.
			if cmd.Err() == nil &&
				cmd.Val() != "" {

				results[index] =
					worker.PublishConfirmed

			} else {
				results[index] =
					worker.PublishUnconfirmed

				unconfirmed = true
			}

			// Do not retain command objects unnecessarily.
			commands[i] = nil
		}

		if pipelineErr != nil {
			// Stop sending further chunks during an outage.
			// Already confirmed commands keep their status.
			return attempted, pipelineErr
		}

		if unconfirmed {
			return attempted,
				errUnconfirmedPipeline
		}
	}

	return attempted, nil
}
