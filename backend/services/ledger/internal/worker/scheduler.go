package worker

import (
	"context"
	"time"
)

type scheduler struct {
	cfg Config

	batch int
	idle  time.Duration

	goodCycles uint8
}

func newScheduler(cfg Config) scheduler {
	return scheduler{
		cfg:   cfg,
		batch: cfg.BatchInitial,
		idle:  cfg.PollMin,
	}
}

func (s *scheduler) resetIdle() {
	s.idle = s.cfg.PollMin
}

func (s *scheduler) onEmpty() time.Duration {
	delay := min(
		s.cfg.PollMax,
		s.cfg.PollMin+fullJitter(s.idle),
	)

	if s.idle >= s.cfg.PollMax/2 {
		s.idle = s.cfg.PollMax
	} else {
		s.idle *= 2
	}

	s.goodCycles = 0

	return delay
}

func (s *scheduler) observe(
	requested int,
	claimed int,
	elapsed time.Duration,
	healthy bool,
	probe bool,
) {
	if !healthy || elapsed > s.cfg.TargetCycle {
		s.batch = max(
			s.cfg.BatchMin,
			s.batch/2,
		)

		s.goodCycles = 0

		return
	}

	if probe || claimed != requested {
		s.goodCycles = 0
		return
	}

	s.goodCycles++

	// Require two successful full cycles before growing.
	// This reduces oscillations under bursty workloads.
	if s.goodCycles >= 2 {
		s.batch = min(
			s.cfg.BatchMax,
			s.batch+s.cfg.BatchStep,
		)

		s.goodCycles = 0
	}
}

// One reusable timer per worker.
//
// Every positive-duration wait either consumes the timer
// event or terminates the worker through context cancellation.
func wait(
	ctx context.Context,
	timer *time.Timer,
	delay time.Duration,
) bool {
	if delay <= 0 {
		return ctx.Err() == nil
	}

	timer.Reset(delay)

	select {
	case <-timer.C:
		return ctx.Err() == nil

	case <-ctx.Done():
		return false
	}
}
