package redisstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/redis/rueidis"

	exyron "github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/internal/fault"
	"github.com/DragonUncaged/exyron-go/spec"
)

// formatEvery belongs to the storage format: an upgrade waits for longer than two turns.
const formatEvery = 20 * time.Second

// watchFormat looks at the format marker again and again, until ctx ends or the store has turned
// out to hold another major version.
func (s *Store) watchFormat(ctx context.Context, every time.Duration) {
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		turn, cancel := context.WithTimeout(ctx, formatEvery)
		err := s.checkFormat(turn)
		cancel()
		// Any other error says nothing about the version. The next turn tries again.
		if errors.Is(err, exyron.ErrFormatMismatch) {
			s.mu.Lock()
			s.mismatch = err
			s.mu.Unlock()
			s.endWaits(func(string) bool { return true })
			return
		}
	}
}

// checkFormat returns an ErrFormatMismatch if the store holds another major version of the format.
// It writes the marker if there is none.
func (s *Store) checkFormat(ctx context.Context) error {
	missing, err := s.readFormat(ctx)
	if err != nil || !missing {
		return err
	}
	marker := fmt.Sprintf(`{"major":%d,"minor":%d}`, spec.Major, spec.Minor)
	err = s.askAgain(ctx, func() rueidis.RedisResult {
		return s.client.Do(ctx, s.client.B().Set().Key(s.names.formatMarker).Value(marker).Nx().Build())
	}).Error()
	if err != nil && !rueidis.IsRedisNil(err) {
		return fmt.Errorf("write the format marker: %w", err)
	}
	// Another program may have been first, so what counts is what the store holds now.
	_, err = s.readFormat(ctx)
	return err
}

// readFormat reads the marker and judges it. It reports whether there is none.
func (s *Store) readFormat(ctx context.Context) (missing bool, err error) {
	marker, err := s.askAgain(ctx, func() rueidis.RedisResult {
		return s.client.Do(ctx, s.client.B().Get().Key(s.names.formatMarker).Build())
	}).ToString()
	refusal, refused := rueidis.IsRedisErr(err)
	switch {
	case rueidis.IsRedisNil(err):
		return true, nil
	case refused && strings.HasPrefix(refusal.Error(), "WRONGTYPE"):
		return false, unreadable("its key is not a string")
	case err != nil:
		return false, fmt.Errorf("read the format marker: %w", err)
	}
	return false, judge(marker)
}

// judge returns an ErrFormatMismatch unless the marker has the major version that this program knows.
func judge(marker string) error {
	var fields map[string]any // A struct would also take "Major".
	if err := json.Unmarshal([]byte(marker), &fields); err != nil {
		return unreadable(fmt.Sprintf("%.100q", marker))
	}
	major, ok := fields["major"].(float64)
	minor, ok2 := fields["minor"].(float64)
	if !ok || !ok2 || major != math.Trunc(major) || minor != math.Trunc(minor) {
		return unreadable(fmt.Sprintf("%.100q", marker))
	}
	if major != spec.Major {
		return fault.New(exyron.ErrFormatMismatch, "it holds version %.0f.%.0f, and this program knows version %d.%d",
			major, minor, spec.Major, spec.Minor)
	}
	return nil
}

func unreadable(what string) error {
	return fault.New(exyron.ErrFormatMismatch, "its format marker cannot be read (%s), and this program knows version %d.%d",
		what, spec.Major, spec.Minor)
}
