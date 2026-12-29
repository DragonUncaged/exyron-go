package rpc

import (
	"context"
	"errors"
	"fmt"
	"unicode/utf8"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/rpc/queuev1"
)

// JobIDHeader is the response header in which Call sends the ID of its job as soon as the store
// has it, before it waits. A caller whose wait is cut off reads the ID there and goes on with
// AwaitJob. The name ends in "-bin" because an ID can have any letter, and gRPC takes only ASCII
// in other headers. The libraries of gRPC give the value as bytes, which are the ID in UTF-8.
const JobIDHeader = "exyron-job-id-bin"

// A status travels in the trailers of the response, and some libraries of gRPC take no more than
// 8 KiB of them. So what a status takes from a job or from a request is kept short.
const (
	maxStatusText   = 512  // bytes of the text of a status
	maxStatusIDs    = 2048 // bytes of all job IDs in a status, and of the ID in the header
	maxErrorMessage = 1024 // bytes of the message of a job's error in a status
	maxErrorLabel   = 256  // bytes of the code and of the category of a job's error in a status
)

// failure returns the status of a call that failed, with its one detail.
func failure(code codes.Code, detail *queuev1.ErrorDetail, format string, args ...any) error {
	plain := status.New(code, short(fmt.Sprintf(format, args...), maxStatusText))
	detailed, err := plain.WithDetails(detail)
	if err != nil {
		return plain.Err()
	}
	return detailed.Err()
}

// short returns the start of a text, of at most limit bytes, and never half a letter.
func short(text string, limit int) string {
	if len(text) <= limit {
		return text
	}
	for limit > 0 && !utf8.RuneStart(text[limit]) {
		limit--
	}
	return text[:limit]
}

// shortLabel is short for a text that may be missing.
func shortLabel(text *string, limit int) *string {
	if text == nil || len(*text) <= limit {
		return text
	}
	return new(short(*text, limit))
}

// forStatus returns the IDs of jobs as a status can carry them: all of them, or none if they are
// too long together.
func forStatus(ids []string) []string {
	size := 0
	for _, id := range ids {
		size += len(id)
	}
	if size > maxStatusIDs {
		return nil
	}
	return ids
}

// notSignedIn is the status for a caller that the server does not know.
func notSignedIn() error {
	return failure(codes.Unauthenticated, &queuev1.ErrorDetail{Reason: queuev1.ErrorReason_ERROR_REASON_NOT_SIGNED_IN},
		"the server does not know the caller")
}

// notAllowed is the status for a caller that may not do what it asked for.
func notAllowed(format string, args ...any) error {
	return failure(codes.PermissionDenied, &queuev1.ErrorDetail{Reason: queuev1.ErrorReason_ERROR_REASON_NOT_ALLOWED}, format, args...)
}

// notFound is the status for a job that the store does not have, and just the same for a job in
// a queue that the caller may not use, so that a caller cannot find out by reading which IDs are
// taken. Adding a job still tells it: see the package documentation.
func notFound(id string) error {
	detail := &queuev1.ErrorDetail{Reason: queuev1.ErrorReason_ERROR_REASON_JOB_NOT_FOUND}
	if id != "" {
		detail.JobIds = forStatus([]string{id})
	}
	return failure(codes.NotFound, detail, "there is no job %q for this caller", id)
}

// stopping is the status for a call that the server ends, or does not take, because it stops.
func stopping(ids ...string) error {
	return failure(codes.Unavailable, &queuev1.ErrorDetail{
		Reason: queuev1.ErrorReason_ERROR_REASON_SERVER_STOPPING,
		JobIds: forStatus(ids),
	}, "the server is stopping; ask another one")
}

// tooManyWaiting is the status for a call that would have to wait while no more calls may.
func tooManyWaiting(limit int) error {
	return failure(codes.ResourceExhausted, &queuev1.ErrorDetail{Reason: queuev1.ErrorReason_ERROR_REASON_TOO_MANY_WAITING},
		"%d calls wait for jobs already, and the server lets no more wait; ask again later", limit)
}

// refused is the status for a job of the request that cannot be added.
func refused(field string, err error) error {
	return failure(codes.InvalidArgument, &queuev1.ErrorDetail{
		Reason: queuev1.ErrorReason_ERROR_REASON_INVALID_JOB,
		Field:  field,
	}, "%s: %v", field, err)
}

// ended returns the result of a job that has ended, or the status for one without success.
func ended(job *exyron.Job) ([]byte, error) {
	if job.Status == exyron.StatusCompleted {
		return resultOf(job), nil
	}
	detail := &queuev1.ErrorDetail{
		Reason:    queuev1.ErrorReason_ERROR_REASON_JOB_FAILED,
		JobIds:    forStatus([]string{job.ID}),
		JobStatus: statusOf(job.Status),
	}
	if job.Error != nil {
		detail.JobError = &queuev1.JobError{
			Message:   short(job.Error.Message, maxErrorMessage),
			Code:      shortLabel(job.Error.Code, maxErrorLabel),
			Category:  shortLabel(job.Error.Category, maxErrorLabel),
			Retryable: job.Error.Retryable,
		}
	}
	return nil, failure(codes.FailedPrecondition, detail, "the job %q ended without success, as %s", job.ID, job.Status)
}

// reporter makes the statuses for the errors of the store, and tells the program about those
// that a caller is not shown. Both services have one.
type reporter struct {
	onError func(ctx context.Context, err error) // may be nil
}

// storeFailed returns the status for an error of the client or of the store. ids are the jobs
// that the store was asked about.
//
// What the store says about itself is not for the caller, who gets a fixed text. The error goes
// to OnError.
func (s reporter) storeFailed(ctx context.Context, err error, ids ...string) error {
	detail := &queuev1.ErrorDetail{JobIds: forStatus(ids)}
	switch {
	case errors.Is(err, exyron.ErrInvalidJob), errors.Is(err, exyron.ErrInvalidQueue):
		// The checks of this package come first, so this is one that only the client makes, for
		// several jobs together, or one of a middleware. Nothing went to the store.
		detail.Reason, detail.JobIds = queuev1.ErrorReason_ERROR_REASON_INVALID_JOB, nil
		return failure(codes.InvalidArgument, detail, "%v", err)
	case errors.Is(err, exyron.ErrJobExists):
		detail.Reason = queuev1.ErrorReason_ERROR_REASON_JOB_EXISTS
		if len(ids) == 1 {
			return failure(codes.AlreadyExists, detail, "there is a job %q already", ids[0])
		}
		return failure(codes.AlreadyExists, detail, "there is a job with the id of one of these %d jobs already", len(ids))
	case errors.Is(err, exyron.ErrJobNotFound):
		if len(ids) == 1 {
			return notFound(ids[0])
		}
		return notFound("")
	case errors.Is(err, exyron.ErrFormatMismatch):
		s.report(ctx, err)
		detail.Reason = queuev1.ErrorReason_ERROR_REASON_FORMAT_MISMATCH
		return failure(codes.FailedPrecondition, detail, "the store holds another version of the storage format than this server works with")
	case ctx.Err() != nil:
		detail.Reason = queuev1.ErrorReason_ERROR_REASON_WAIT_ENDED
		return failure(status.FromContextError(ctx.Err()).Code(), detail, "the caller stopped waiting before the store answered")
	default:
		s.report(ctx, err)
		detail.Reason = queuev1.ErrorReason_ERROR_REASON_STORE_UNAVAILABLE
		return failure(codes.Unavailable, detail, "the store did not do what was asked")
	}
}

// waitFailed returns the status for a wait that ended before its job did. waiting is the context
// of the wait, which the server ends when it stops, and ctx the one of the call.
func (s *service) waitFailed(ctx, waiting context.Context, err error, id string) error {
	switch {
	case errors.Is(err, exyron.ErrJobNotFound), errors.Is(err, exyron.ErrFormatMismatch):
		return s.storeFailed(ctx, err, id)
	case errors.Is(context.Cause(waiting), errStopping):
		return stopping(id)
	case ctx.Err() != nil:
		return failure(status.FromContextError(ctx.Err()).Code(), &queuev1.ErrorDetail{
			Reason: queuev1.ErrorReason_ERROR_REASON_WAIT_ENDED,
			JobIds: forStatus([]string{id}),
		}, "the wait for the job %q ended before the job did; AwaitJob waits for it again", id)
	default:
		return s.storeFailed(ctx, err, id)
	}
}

// report tells the program about an error that the caller is not shown.
func (s reporter) report(ctx context.Context, err error) {
	if s.onError != nil {
		s.onError(ctx, err)
	}
}
