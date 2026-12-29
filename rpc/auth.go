package rpc

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/x509"
	"errors"
	"slices"
	"strings"

	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
)

// Identity says who a caller is and what it may do. The zero value may do nothing.
type Identity struct {
	// Name is for the program itself, such as for a log or for a middleware of the client. The
	// server does not read it.
	Name string
	// Queues are the queues that the caller may use. It may read the jobs in them and wait for
	// them. With CanEnqueue it may add jobs to them, and with CanWork it may run their jobs.
	Queues []string
	// AllQueues lets the caller use every queue, whatever Queues says.
	AllQueues bool
	// CanEnqueue lets the caller add jobs, with Enqueue, EnqueueBatch and Call.
	CanEnqueue bool
	// CanWork lets the caller run jobs, with the methods of the WorkerService: it fetches jobs
	// of its queues, renews its claims on them, and says what happened in each run. The two are
	// separate: a caller that only adds jobs cannot take any, and a worker adds none unless it
	// has CanEnqueue too.
	CanWork bool
}

// allows reports whether the caller may use a queue.
func (i Identity) allows(queue string) bool {
	return i.AllQueues || slices.Contains(i.Queues, queue)
}

// Authenticator decides who a caller is. The server asks it once for each call, before anything
// is done with the request, with the context of the call and the full name of the method, such
// as "/exyron.queue.v1.ClientService/Enqueue". The context has what the caller sent, which
// [BearerToken] reads, and how it is connected, which [ClientCertificate] reads.
//
// An error means that the caller is not let in. The caller gets the status UNAUTHENTICATED
// without the text of the error. If the error is a status of the gRPC status package, the caller
// gets that status in its place.
//
// It is asked about every call: those of the health service and of reflection too, and those of
// methods that the server does not have. A load balancer that checks the health can often not
// sign in. To answer it, return the zero Identity for the methods that start with
// "/grpc.health.v1.Health/": it may use no queue and add no job.
//
// Many calls ask at the same time.
//
// No Authenticator in this package lets everyone in. A program that wants that has to write it
// out.
type Authenticator func(ctx context.Context, method string) (Identity, error)

type identityKey struct{}

// IdentityFromContext returns the caller of the call that ctx belongs to. The context that the
// server passes on has it, so a middleware of the [exyron.Client] sees who adds a job. It reports
// false if ctx is not that of a call that has signed in.
func IdentityFromContext(ctx context.Context) (Identity, bool) {
	identity, ok := ctx.Value(identityKey{}).(Identity)
	return identity, ok
}

func withIdentity(ctx context.Context, identity Identity) context.Context {
	return context.WithValue(ctx, identityKey{}, identity)
}

// BearerToken returns the token that the caller sent in the metadata "authorization", in the form
// "Bearer <token>". It reports false if there is none, or more than one.
func BearerToken(ctx context.Context) (string, bool) {
	values := metadata.ValueFromIncomingContext(ctx, "authorization")
	if len(values) != 1 {
		return "", false
	}
	scheme, token, found := strings.Cut(values[0], " ")
	if !found || !strings.EqualFold(scheme, "Bearer") || token == "" {
		return "", false
	}
	return token, true
}

// SameToken reports whether two tokens are the same. The time it takes does not depend on where
// they differ, so a caller cannot find a token one letter after the other. Use it in an
// [Authenticator] in place of ==.
func SameToken(given, known string) bool {
	a, b := sha256.Sum256([]byte(given)), sha256.Sum256([]byte(known))
	return subtle.ConstantTimeCompare(a[:], b[:]) == 1
}

// Tokens returns an [Authenticator] for callers that each have a token, which they send as
// [BearerToken] reads it. The map has the Identity for each token. A caller without a token, or
// with one that is not in the map, is not let in. An empty token in the map is left out, since
// it would let in a caller that sends none.
//
// It compares as [SameToken] does, and with every token of the map each time.
func Tokens(identities map[string]Identity) Authenticator {
	type known struct {
		sum      [sha256.Size]byte
		identity Identity
	}
	list := make([]known, 0, len(identities))
	for token, identity := range identities {
		if token == "" {
			continue
		}
		identity.Queues = slices.Clone(identity.Queues)
		list = append(list, known{sum: sha256.Sum256([]byte(token)), identity: identity})
	}
	return func(ctx context.Context, _ string) (Identity, error) {
		token, ok := BearerToken(ctx)
		if !ok {
			return Identity{}, errors.New("the caller sent no token")
		}
		sum := sha256.Sum256([]byte(token))
		found := -1
		for i := range list { // All of them, so that the time does not tell which one it is.
			if subtle.ConstantTimeCompare(sum[:], list[i].sum[:]) == 1 {
				found = i
			}
		}
		if found < 0 {
			return Identity{}, errors.New("the token of the caller is not known")
		}
		return list[found].identity, nil
	}
}

// ClientCertificate returns the certificate with which the caller proved who it is. That needs
// mutual TLS: the TLS of the [Config] has to ask for a certificate and to check it, with
// ClientAuth and ClientCAs. It reports false for a caller without a certificate that was checked.
func ClientCertificate(ctx context.Context) (*x509.Certificate, bool) {
	caller, ok := peer.FromContext(ctx)
	if !ok {
		return nil, false
	}
	info, ok := caller.AuthInfo.(credentials.TLSInfo)
	if !ok || len(info.State.VerifiedChains) == 0 || len(info.State.VerifiedChains[0]) == 0 {
		return nil, false
	}
	return info.State.VerifiedChains[0][0], true
}
