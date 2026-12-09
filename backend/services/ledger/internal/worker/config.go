package worker

import (
	"errors"
	"time"
)

const (
	MaxBatch      = 256
	MaxEventBytes = 16 << 10
)

type Config struct {
	Workers int

	BatchMin     int
	BatchInitial int
	BatchMax     int
	BatchStep    int

	TargetCycle time.Duration

	PollMin time.Duration
	PollMax time.Duration

	LeaseDuration time.Duration
	LeaseSafety   time.Duration

	ClaimTimeout   time.Duration
	PublishTimeout time.Duration
	FinishTimeout  time.Duration

	RetryBase time.Duration
	RetryCap  time.Duration

	RepublishAfter time.Duration
	InvalidAfter   time.Duration
}

func DefaultConfig() Config {
	return Config{
		Workers: 3,

		BatchMin:     16,
		BatchInitial: 64,
		BatchMax:     256,
		BatchStep:    16,

		TargetCycle: 25 * time.Millisecond,

		PollMin: 20 * time.Millisecond,
		PollMax: 250 * time.Millisecond,

		LeaseDuration: 30 * time.Second,
		LeaseSafety:   3 * time.Second,

		ClaimTimeout:   2 * time.Second,
		PublishTimeout: 2 * time.Second,
		FinishTimeout:  2 * time.Second,

		RetryBase: 250 * time.Millisecond,
		RetryCap:  30 * time.Second,

		RepublishAfter: time.Minute,
		InvalidAfter:   5 * time.Minute,
	}
}

func (c Config) validate() error {
	switch {
	case c.Workers < 1 || c.Workers > 64:
		return errors.New("worker: invalid concurrency")

	case c.BatchMin < 1 ||
		c.BatchInitial < c.BatchMin ||
		c.BatchMax < c.BatchInitial ||
		c.BatchMax > MaxBatch ||
		c.BatchStep < 1 ||
		c.BatchStep > c.BatchMax:
		return errors.New("worker: invalid batch policy")

	case c.TargetCycle <= 0 ||
		c.TargetCycle > time.Second:
		return errors.New("worker: invalid cycle latency")

	case c.PollMin < time.Millisecond ||
		c.PollMax < c.PollMin ||
		c.PollMax > 10*time.Second:
		return errors.New("worker: invalid polling policy")

	case c.LeaseDuration < time.Second ||
		c.LeaseDuration > 5*time.Minute ||
		c.LeaseSafety < time.Second ||
		c.LeaseSafety >= c.LeaseDuration:
		return errors.New("worker: invalid lease policy")

	case c.ClaimTimeout <= 0 ||
		c.PublishTimeout <= 0 ||
		c.FinishTimeout <= 0 ||
		c.ClaimTimeout > time.Minute ||
		c.PublishTimeout > time.Minute ||
		c.FinishTimeout > time.Minute:
		return errors.New("worker: invalid timeout")

	case c.ClaimTimeout+
		c.PublishTimeout+
		c.FinishTimeout+
		c.LeaseSafety >= c.LeaseDuration:
		return errors.New("worker: insufficient lease budget")

	case c.RetryBase < c.PollMin ||
		c.RetryCap < c.RetryBase ||
		c.RetryCap > time.Minute:
		return errors.New("worker: invalid backoff policy")

	case c.RepublishAfter < time.Second ||
		c.RepublishAfter > 12*time.Hour ||
		c.InvalidAfter < time.Minute ||
		c.InvalidAfter > 12*time.Hour:
		return errors.New("worker: invalid delivery schedule")
	}

	return nil
}
