// Package examples builds the programs in its folders and runs them as processes of their own.
package examples

import (
	"net"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/DragonUncaged/exyron-go/rpc/queuev1"
)

// Each part is named in .github/workflows/ci.yml too, where a part that did not run is a failure.
func TestExamples(t *testing.T) {
	checkServer(t)
	bin := t.TempDir()
	build := exec.CommandContext(t.Context(), "go", "build", "-o", bin, "./...") //nolint:gosec // a folder of our own
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("the examples do not build: %v\n%s", err, output)
	}

	t.Run("Mail", func(t *testing.T) {
		enqueue := start(t, bin, "enqueue", "ada@example.com", "grace@example.com")
		enqueue.end()
		worker := start(t, bin, "worker")
		worker.prints("mail to ada@example.com: Hello")
		worker.prints("mail to grace@example.com: Hello")
		worker.stop()
	})
	t.Run("Call", func(t *testing.T) {
		call := start(t, bin, "call", "how many words are these")
		call.end()
		call.prints("5 words")
	})
	t.Run("GRPCServer", func(t *testing.T) { testServer(t, bin) })
}

// testServer adds a mail through the server. The worker of the mail example sends it.
func testServer(t *testing.T, bin string) {
	t.Setenv("SHOP_TOKEN", "token-of-the-shop")
	t.Setenv("MAILER_TOKEN", "token-of-the-mailer")
	address := freeAddress(t)
	worker := start(t, bin, "worker")
	server := start(t, bin, "grpcserver", "-listen", address)

	conn, err := grpc.NewClient("passthrough:///"+address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	call := func(token string) error {
		ctx := metadata.AppendToOutgoingContext(t.Context(), "authorization", "Bearer "+token)
		_, err := queuev1.NewClientServiceClient(conn).Call(ctx, &queuev1.CallRequest{Job: &queuev1.NewJob{
			Name: "mail.send", PayloadJson: []byte(`{"to":"lin@example.com","subject":"Hello"}`),
		}}, grpc.WaitForReady(true))
		return err
	}
	if err := call("token-of-the-shop"); err != nil {
		t.Errorf("the call of the shop: %v", err)
	}
	worker.prints("mail to lin@example.com: Hello")
	if err := call("token-of-the-mailer"); status.Code(err) != codes.PermissionDenied {
		t.Errorf("a worker that adds a job gets %v", err)
	}
	if err := call("another-token"); status.Code(err) != codes.Unauthenticated {
		t.Errorf("a stranger gets %v", err)
	}
	server.stop()
	worker.stop()
}

// checkServer skips the test if there is no Redis to test with. On GitHub that is a failure.
func checkServer(t *testing.T) {
	t.Helper()
	const variable = "EXYRON_REDIS_URL"
	address := os.Getenv(variable)
	if address == "" {
		if os.Getenv("GITHUB_ACTIONS") != "" {
			t.Fatalf("%s is not set", variable)
		}
		t.Skipf("skipped: %s is not set, for example to redis://localhost:6390", variable)
	}
	u, err := url.Parse(address)
	if err != nil {
		t.Fatalf("%s is not a URL", variable)
	}
	// A Redis on the usual port is likely to hold data that somebody needs.
	if port := u.Port(); port == "" || port == "6379" {
		t.Fatalf("%s names port 6379, where the tests do not run", variable)
	}
}

func freeAddress(t *testing.T) string {
	t.Helper()
	var listen net.ListenConfig
	listener, err := listen.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = listener.Close() }()
	return listener.Addr().String()
}

// program is an example under way.
type program struct {
	t      *testing.T
	name   string
	cmd    *exec.Cmd
	output *output
}

func start(t *testing.T, bin, name string, args ...string) *program {
	t.Helper()
	p := &program{t: t, name: name, output: &output{}}
	p.cmd = exec.CommandContext(t.Context(), filepath.Join(bin, name), args...) //nolint:gosec // our own programs
	p.cmd.Stdout, p.cmd.Stderr = p.output, p.output
	if err := p.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = p.cmd.Process.Kill() // It has ended before, unless the test failed.
		_ = p.cmd.Wait()
		t.Logf("%s printed:\n%s", name, p.output)
	})
	return p
}

// prints waits until the program has printed a text.
func (p *program) prints(text string) {
	p.t.Helper()
	for end := time.Now().Add(30 * time.Second); !strings.Contains(p.output.String(), text); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(end) {
			p.t.Fatalf("%s has not printed %q", p.name, text)
		}
	}
}

// stop asks the program to stop, as Ctrl-C does.
func (p *program) stop() {
	p.t.Helper()
	if err := p.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		p.t.Fatalf("%s: %v", p.name, err)
	}
	p.end()
}

// end waits for the end of the program, which has to be without an error.
func (p *program) end() {
	p.t.Helper()
	if err := p.cmd.Wait(); err != nil {
		p.t.Fatalf("%s: %v", p.name, err)
	}
}

// output keeps what a program prints.
type output struct {
	mu   sync.Mutex
	text strings.Builder
}

func (o *output) Write(text []byte) (int, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.text.Write(text)
}

func (o *output) String() string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.text.String()
}
