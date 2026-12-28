package redisstore

import (
	"context"
	"fmt"

	"github.com/redis/rueidis"

	exyron "github.com/DragonUncaged/exyron-go"
)

// Pause implements [exyron.Pauser].
func (s *Store) Pause(ctx context.Context, queue string) (bool, error) {
	if err := exyron.CheckQueue(queue); err != nil {
		return false, err
	}
	return s.setPaused(ctx, func() rueidis.Completed {
		return s.client.B().Sadd().Key(s.names.paused).Member(queue).Build()
	})
}

// Resume implements [exyron.Pauser].
func (s *Store) Resume(ctx context.Context, queue string) (bool, error) {
	return s.setPaused(ctx, func() rueidis.Completed {
		return s.client.B().Srem().Key(s.names.paused).Member(queue).Build()
	})
}

// setPaused sends a command that answers how many names it added to the paused queues, or took
// away. A second try would answer that nothing changed, although the first one changed it.
func (s *Store) setPaused(ctx context.Context, command func() rueidis.Completed) (bool, error) {
	if err := s.usable(ctx); err != nil {
		return false, err
	}
	n, err := s.ask(ctx, func() rueidis.RedisResult { return s.client.Do(ctx, command()) }).ToInt64()
	if err != nil {
		return false, fmt.Errorf("redisstore: pause or resume: %w", err)
	}
	return n > 0, nil
}

// Paused implements [exyron.Pauser].
func (s *Store) Paused(ctx context.Context, queue string) (bool, error) {
	if err := s.usable(ctx); err != nil {
		return false, err
	}
	n, err := s.askAgain(ctx, func() rueidis.RedisResult {
		return s.client.Do(ctx, s.client.B().Sismember().Key(s.names.paused).Member(queue).Build())
	}).ToInt64()
	if err != nil {
		return false, fmt.Errorf("redisstore: paused: %w", err)
	}
	return n > 0, nil
}
