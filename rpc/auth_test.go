package rpc

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"slices"
	"testing"

	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
)

// sent returns the context of a call whose caller sent this metadata.
func sent(t *testing.T, pairs ...string) context.Context {
	t.Helper()
	return metadata.NewIncomingContext(t.Context(), metadata.Pairs(pairs...))
}

func TestBearerToken(t *testing.T) {
	for _, c := range []struct {
		name  string
		pairs []string
		token string
	}{
		{name: "a token", pairs: []string{"authorization", "Bearer secret"}, token: "secret"},
		{name: "the scheme in small letters", pairs: []string{"authorization", "bearer secret"}, token: "secret"},
		{name: "a token with a space", pairs: []string{"authorization", "Bearer a b"}, token: "a b"},
		{name: "no metadata"},
		{name: "another scheme", pairs: []string{"authorization", "Basic secret"}},
		{name: "no token", pairs: []string{"authorization", "Bearer "}},
		{name: "only the scheme", pairs: []string{"authorization", "Bearer"}},
		{name: "two tokens", pairs: []string{"authorization", "Bearer one", "authorization", "Bearer two"}},
	} {
		token, ok := BearerToken(sent(t, c.pairs...))
		if token != c.token || ok != (c.token != "") {
			t.Errorf("%s: BearerToken returned %q, %t", c.name, token, ok)
		}
	}
	if token, ok := BearerToken(t.Context()); ok {
		t.Errorf("outside of a call, BearerToken returned %q", token)
	}
}

func TestSameToken(t *testing.T) {
	for _, c := range []struct {
		given, known string
		same         bool
	}{
		{"secret", "secret", true},
		{"", "", true},
		{"secret", "secreT", false},
		{"secret", "secret ", false},
		{"", "secret", false},
		{"secret", "", false},
	} {
		if SameToken(c.given, c.known) != c.same {
			t.Errorf("SameToken(%q, %q) is %t", c.given, c.known, !c.same)
		}
	}
}

func TestTokens(t *testing.T) {
	queues := []string{"mail"}
	authenticate := Tokens(map[string]Identity{
		"writer": {Name: "shop", Queues: queues, CanEnqueue: true},
		"reader": {Name: "desk", AllQueues: true},
		"":       {Name: "nobody", AllQueues: true, CanEnqueue: true},
	})
	queues[0] = "changed" // The map belongs to the caller again.

	writer, err := authenticate(sent(t, "authorization", "Bearer writer"), "/any/Method")
	if err != nil || writer.Name != "shop" || !slices.Equal(writer.Queues, []string{"mail"}) || !writer.CanEnqueue || writer.AllQueues {
		t.Errorf("for the first token the caller is %+v, %v", writer, err)
	}
	reader, err := authenticate(sent(t, "authorization", "Bearer reader"), "/any/Method")
	if err != nil || reader.Name != "desk" || reader.CanEnqueue || !reader.AllQueues {
		t.Errorf("for the second token the caller is %+v, %v", reader, err)
	}
	for name, ctx := range map[string]context.Context{
		"no token":         sent(t),
		"an unknown token": sent(t, "authorization", "Bearer write"),
		"an empty token":   sent(t, "authorization", "Bearer "),
		"another scheme":   sent(t, "authorization", "Basic writer"),
	} {
		if caller, err := authenticate(ctx, "/any/Method"); err == nil || caller.Name != "" || caller.AllQueues || caller.CanEnqueue {
			t.Errorf("with %s the caller is %+v, %v", name, caller, err)
		}
	}
	if _, err := Tokens(nil)(sent(t, "authorization", "Bearer writer"), "/any/Method"); err == nil {
		t.Error("without tokens a caller was let in")
	}
}

func TestIdentity(t *testing.T) {
	if (Identity{}).allows("mail") || (Identity{CanEnqueue: true}).allows("") {
		t.Error("the zero Identity may use a queue")
	}
	some := Identity{Queues: []string{"mail", "bills"}}
	if !some.allows("mail") || !some.allows("bills") || some.allows("Mail") || some.allows("") {
		t.Error("an Identity with two queues does not allow just these")
	}
	if all := (Identity{AllQueues: true}); !all.allows("mail") || !all.allows("") {
		t.Error("an Identity with AllQueues does not allow every queue")
	}

	if caller, ok := IdentityFromContext(t.Context()); ok {
		t.Errorf("a context without a caller has %+v", caller)
	}
	caller, ok := IdentityFromContext(withIdentity(t.Context(), Identity{Name: "shop"}))
	if !ok || caller.Name != "shop" {
		t.Errorf("the caller of the context is %+v, %t", caller, ok)
	}
}

func TestClientCertificate(t *testing.T) {
	leaf := &x509.Certificate{Subject: pkix.Name{CommonName: "shop"}}
	root := &x509.Certificate{Subject: pkix.Name{CommonName: "root"}}
	with := func(info credentials.AuthInfo) context.Context {
		return peer.NewContext(t.Context(), &peer.Peer{AuthInfo: info})
	}
	checked := credentials.TLSInfo{State: tls.ConnectionState{
		PeerCertificates: []*x509.Certificate{leaf},
		VerifiedChains:   [][]*x509.Certificate{{leaf, root}},
	}}
	if certificate, ok := ClientCertificate(with(checked)); !ok || certificate != leaf {
		t.Errorf("with a certificate that was checked, ClientCertificate returned %v, %t", certificate, ok)
	}

	shown := credentials.TLSInfo{State: tls.ConnectionState{PeerCertificates: []*x509.Certificate{leaf}}}
	for name, ctx := range map[string]context.Context{
		"no connection":                     t.Context(),
		"no TLS":                            with(nil),
		"TLS without a certificate":         with(credentials.TLSInfo{}),
		"a certificate that nobody checked": with(shown),
		"a chain that is empty":             with(credentials.TLSInfo{State: tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{}}}}),
	} {
		if certificate, ok := ClientCertificate(ctx); ok || certificate != nil {
			t.Errorf("with %s, ClientCertificate returned %v, %t", name, certificate, ok)
		}
	}
}
