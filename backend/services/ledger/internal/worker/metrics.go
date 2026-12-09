package worker

import "sync/atomic"

type metric uint8

const (
	mClaimed metric = iota
	mAttempted

	mConfirmed
	mUnconfirmed
	mInvalid
	mNotAttempted

	mFinishApplied
	mFinishSkipped

	mClaimErrors
	mFinishErrors
	mBrokerErrors

	mEmptyPolls
	mBreakerWaits
	mBatches

	mClaimNanos
	mPublishNanos
	mFinishNanos

	metricCount
)

type metricShard struct {
	values [metricCount]atomic.Uint64

	// Separate adjacent workers' actively updated counters.
	// This is padding, not a portable cache-line alignment guarantee.
	_ [64]byte
}

func (s *metricShard) add(
	key metric,
	value uint64,
) {
	if value != 0 {
		s.values[key].Add(value)
	}
}

type Stats struct {
	Claimed   uint64
	Attempted uint64

	Confirmed    uint64
	Unconfirmed  uint64
	Invalid      uint64
	NotAttempted uint64

	FinishApplied uint64
	FinishSkipped uint64

	ClaimErrors  uint64
	FinishErrors uint64
	BrokerErrors uint64

	EmptyPolls   uint64
	BreakerWaits uint64
	Batches      uint64

	ClaimNanos   uint64
	PublishNanos uint64
	FinishNanos  uint64
}

func (r *Relay) Stats() Stats {
	var totals [metricCount]uint64

	for i := range r.metrics {
		shard := &r.metrics[i]

		for m := metric(0); m < metricCount; m++ {
			totals[m] += shard.values[m].Load()
		}
	}

	return Stats{
		Claimed:   totals[mClaimed],
		Attempted: totals[mAttempted],

		Confirmed:    totals[mConfirmed],
		Unconfirmed:  totals[mUnconfirmed],
		Invalid:      totals[mInvalid],
		NotAttempted: totals[mNotAttempted],

		FinishApplied: totals[mFinishApplied],
		FinishSkipped: totals[mFinishSkipped],

		ClaimErrors:  totals[mClaimErrors],
		FinishErrors: totals[mFinishErrors],
		BrokerErrors: totals[mBrokerErrors],

		EmptyPolls:   totals[mEmptyPolls],
		BreakerWaits: totals[mBreakerWaits],
		Batches:      totals[mBatches],

		ClaimNanos:   totals[mClaimNanos],
		PublishNanos: totals[mPublishNanos],
		FinishNanos:  totals[mFinishNanos],
	}
}
