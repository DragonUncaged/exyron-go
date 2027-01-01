package redisstore

import (
	"context"
	"crypto/sha1" //nolint:gosec // Redis finds a script by the SHA-1 of its text.
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/redis/rueidis"

	exyron "github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/spec"
)

// errNoAnswer is the error of a call that Redis did not answer, because the connection was lost or
// could not be made. Redis may have run it.
var errNoAnswer = errors.New("no answer from Redis")

// script is a script of the storage format.
type script struct{ text, sha string }

// scripts are those that this store runs. Each has the name of its file in spec/lua.
type scripts struct {
	enqueueJobs, scheduleJob, promoteJobs, claimJobs, ackJob, nackJob, returnHeldJobs, confirmJobs, recoverJobs script
	lookForJobs, activateJob, ackAndClaim                                                                       script
}

func loadScripts() (all scripts, err error) {
	for name, to := range map[string]*script{
		"enqueueJobs":    &all.enqueueJobs,
		"scheduleJob":    &all.scheduleJob,
		"promoteJobs":    &all.promoteJobs,
		"claimJobs":      &all.claimJobs,
		"ackJob":         &all.ackJob,
		"nackJob":        &all.nackJob,
		"returnHeldJobs": &all.returnHeldJobs,
		"confirmJobs":    &all.confirmJobs,
		"recoverJobs":    &all.recoverJobs,
		"lookForJobs":    &all.lookForJobs,
		"activateJob":    &all.activateJob,
		"ackAndClaim":    &all.ackAndClaim,
	} {
		text, err := spec.Script(name)
		if err != nil {
			return all, fmt.Errorf("redisstore: %w", err)
		}
		sum := sha1.Sum([]byte(text)) //nolint:gosec // see the import
		*to = script{text: text, sha: hex.EncodeToString(sum[:])}
	}
	return all, nil
}

// command returns the command that runs a script which Redis already has.
func (s *Store) command(script script, keys, args []string) rueidis.Completed {
	return s.client.B().Evalsha().Sha1(script.sha).Numkeys(int64(len(keys))).Key(keys...).Arg(args...).Build()
}

// eval runs a script. It sends the text if Redis does not have the script, for example after a
// restart. Redis did nothing then, so this is no second try.
func (s *Store) eval(ctx context.Context, script script, keys, args []string) rueidis.RedisResult {
	reply := s.client.Do(ctx, s.command(script, keys, args))
	if refusal, ok := rueidis.IsRedisErr(reply.Error()); ok && refusal.IsNoScript() {
		reply = s.client.Do(ctx, s.client.B().Eval().Script(script.text).
			Numkeys(int64(len(keys))).Key(keys...).Arg(args...).Build())
	}
	return reply
}

// run runs a script once and returns the reply as ask does.
//
// A worker does this for every job. So the call that through would make directly is made here, where
// it needs no function, and so no memory of its own. keys and args are copied for the other way, so
// that those of the caller need none either.
func (s *Store) run(ctx context.Context, script script, keys, args []string) rueidis.RedisResult {
	if ctx.Err() == nil {
		if since, ok := s.gate.enter(); ok {
			reply := s.eval(ctx, script, keys, args)
			err := reply.NonRedisError()
			s.gate.leave(since, err)
			if !errors.Is(err, errNotNow) {
				return s.shown(ctx, reply)
			}
		}
	}
	ownKeys, ownArgs := slices.Clone(keys), slices.Clone(args)
	return s.ask(ctx, func() rueidis.RedisResult { return s.eval(ctx, script, ownKeys, ownArgs) })
}

// ask makes one call of the driver and returns the reply. If there is none, the error in it is
// one that the user of a store may see: that of ctx, an ErrStoreClosed or an errNoAnswer.
func (s *Store) ask(ctx context.Context, call func() rueidis.RedisResult) rueidis.RedisResult {
	var reply rueidis.RedisResult
	if err := s.through(ctx, func() error {
		reply = call()
		return reply.NonRedisError()
	}); err != nil {
		return rueidis.NewErrorResult(err)
	}
	return s.shown(ctx, reply)
}

// shown returns a reply of the driver with the error that the user of a store may see, if it has
// one that is not from Redis.
func (s *Store) shown(ctx context.Context, reply rueidis.RedisResult) rueidis.RedisResult {
	if err := reply.NonRedisError(); err != nil {
		return rueidis.NewErrorResult(s.visible(ctx, err))
	}
	return reply
}

// askAgain is like ask, but tries once more if there was no answer. It is for calls that change
// nothing when they are run a second time, and give the same answer. Those that give
// another one use ask, and look at hasNoAnswer.
func (s *Store) askAgain(ctx context.Context, call func() rueidis.RedisResult) rueidis.RedisResult {
	reply := s.ask(ctx, call)
	if hasNoAnswer(reply) {
		reply = s.ask(ctx, call)
	}
	return reply
}

// askAll is like ask for several commands that are sent together. call returns n replies.
func (s *Store) askAll(ctx context.Context, n int, call func() []rueidis.RedisResult) []rueidis.RedisResult {
	var replies []rueidis.RedisResult
	if err := s.through(ctx, func() error {
		replies = call()
		for _, reply := range replies {
			if err := reply.NonRedisError(); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		failed := make([]rueidis.RedisResult, n)
		for i := range failed {
			failed[i] = rueidis.NewErrorResult(err)
		}
		return failed
	}
	for i, reply := range replies {
		if err := reply.NonRedisError(); err != nil {
			replies[i] = rueidis.NewErrorResult(s.visible(ctx, err))
		}
	}
	return replies
}

// through makes a call of the driver, which returns an error if there was no answer. It returns
// one itself, and at once, if ctx ends or the store is closed. The call may still go on then, and
// what it sets must not be read.
func (s *Store) through(ctx context.Context, call func() error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if since, ok := s.gate.enter(); ok {
		err := call()
		s.gate.leave(since, err)
		if !errors.Is(err, errNotNow) {
			return nil
		}
	}
	done := make(chan struct{})
	if !s.spawn(func() {
		s.gate.around(call)
		close(done)
	}) {
		return exyron.ErrStoreClosed
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func hasNoAnswer(reply rueidis.RedisResult) bool {
	return errors.Is(reply.NonRedisError(), errNoAnswer)
}

// visible returns the error for the user when the driver has no reply but err.
func (s *Store) visible(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if s.isClosed() {
		return exyron.ErrStoreClosed
	}
	text := err.Error()
	switch {
	case s.password != "" && strings.Contains(text, s.password):
		// An old server repeats the command that it does not know. The cause would tell too.
		return fmt.Errorf("%w: %s", errNoAnswer, strings.ReplaceAll(text, s.password, "xxxxx"))
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		// This call waited for a connection that another one was making when its context ended.
		return fmt.Errorf("%w: no connection was made: %s", errNoAnswer, text)
	}
	return fmt.Errorf("%w: %w", errNoAnswer, err)
}
