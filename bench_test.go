package smtp_test

import (
	"fmt"
	"io"
	"net"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/emersion/go-smtp"
)

// The benchmarks in this file count the memory that the library itself uses.
// The other side of each connection is in memory, sends a fixed text and
// allocates nothing.

// discardBackend accepts every message and keeps only their number.
type discardBackend struct {
	messages int64
}

func (be *discardBackend) NewSession(*smtp.Conn) (smtp.Session, error) {
	return discardSession{be}, nil
}

type discardSession struct{ be *discardBackend }

func (discardSession) Reset()                               {}
func (discardSession) Logout() error                        { return nil }
func (discardSession) Mail(string, *smtp.MailOptions) error { return nil }
func (discardSession) Rcpt(string, *smtp.RcptOptions) error { return nil }

func (s discardSession) Data(r io.Reader) error {
	if _, err := io.Copy(io.Discard, r); err != nil {
		return err
	}
	atomic.AddInt64(&s.be.messages, 1)
	return nil
}

// scriptConn is the connection of a client that sends all it has to say at
// once and ignores the replies.
type scriptConn struct {
	net.Conn
	in     strings.Reader
	closed chan struct{}
	// idle, if set, is told that the server waits for more. The connection
	// then stays open until it is closed.
	idle *sync.WaitGroup
}

func (c *scriptConn) Read(p []byte) (int, error) {
	n, err := c.in.Read(p)
	if err == io.EOF && c.idle != nil {
		c.idle.Done()
		<-c.closed
	}
	return n, err
}

func (c *scriptConn) Write(p []byte) (int, error)      { return len(p), nil }
func (c *scriptConn) SetReadDeadline(time.Time) error  { return nil }
func (c *scriptConn) SetWriteDeadline(time.Time) error { return nil }

// Close does not wait: the server closes a connection twice if it is shut down
// at the moment that the connection ends.
func (c *scriptConn) Close() error {
	select {
	case c.closed <- struct{}{}:
	default:
	}
	return nil
}

type connListener chan net.Conn

func (l connListener) Accept() (net.Conn, error) {
	c, ok := <-l
	if !ok {
		return nil, net.ErrClosed
	}
	return c, nil
}

func (l connListener) Close() error   { close(l); return nil }
func (l connListener) Addr() net.Addr { return &net.TCPAddr{} }

const (
	scriptGreet    = "EHLO client.example.org\r\n"
	scriptEnvelope = "MAIL FROM:<sender@example.org> BODY=8BITMIME\r\nRCPT TO:<recipient@example.com>\r\n"
)

// BenchmarkServer handles one connection per op.
func BenchmarkServer(b *testing.B) {
	body := strings.Repeat("The quick brown fox jumps over the lazy dog.\r\n", 100<<10/46)
	bdat := func(chunk string, last string) string {
		return fmt.Sprintf("BDAT %d%s\r\n%s", len(chunk), last, chunk)
	}

	for _, bc := range []struct {
		name     string
		script   string
		messages int
	}{
		{"greet", scriptGreet, 0},
		{"message", scriptGreet + scriptEnvelope + "DATA\r\nSubject: hi\r\n\r\nhello\r\n.\r\n", 1},
		{"100recipients", scriptGreet + scriptEnvelope +
			strings.Repeat("RCPT TO:<recipient@example.com>\r\n", 99) + "DATA\r\nSubject: hi\r\n\r\nhello\r\n.\r\n", 1},
		{"100KiB/DATA", scriptGreet + scriptEnvelope + "DATA\r\n" + body + ".\r\n", 1},
		{"100KiB/BDAT", scriptGreet + scriptEnvelope + bdat(body, " LAST"), 1},
		{"100KiB/BDATx10", scriptGreet + scriptEnvelope +
			strings.Repeat(bdat(body[:10<<10], ""), 9) + bdat(body[:10<<10], " LAST"), 1},
	} {
		b.Run(bc.name, func(b *testing.B) {
			be := &discardBackend{}
			s := smtp.NewServer(be)
			s.Domain = "localhost"
			l := make(connListener)
			go s.Serve(l)
			defer s.Close()

			c := &scriptConn{closed: make(chan struct{}, 1)}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				c.in.Reset(bc.script)
				l <- c
				<-c.closed
			}
			b.StopTimer()

			if want := int64(b.N * bc.messages); be.messages != want {
				b.Fatalf("the backend got %d messages, want %d", be.messages, want)
			}
		})
	}
}

// BenchmarkServer_idle opens one connection per op and reports what each holds
// while it waits for a command. Run it with -benchtime=5000x or so.
func BenchmarkServer_idle(b *testing.B) {
	s := smtp.NewServer(&discardBackend{})
	s.Domain = "localhost"
	l := make(connListener)
	go s.Serve(l)
	defer s.Close()

	var idle sync.WaitGroup
	conns := make([]*scriptConn, b.N)
	for i := range conns {
		conns[i] = &scriptConn{closed: make(chan struct{}, 1), idle: &idle}
		conns[i].in.Reset(scriptGreet)
	}
	idle.Add(b.N)

	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	for _, c := range conns {
		l <- c
	}
	idle.Wait()
	runtime.GC()
	runtime.ReadMemStats(&after)

	b.ReportMetric(float64(after.HeapAlloc-before.HeapAlloc)/float64(b.N), "heap-B/conn")
	b.ReportMetric(float64(after.StackInuse-before.StackInuse)/float64(b.N), "stack-B/conn")
	runtime.KeepAlive(conns)
}

// replyConn is the connection of a server that gives the same replies again
// and again.
type replyConn struct {
	net.Conn
	replies string
	in      strings.Reader
}

func (c *replyConn) Read(p []byte) (int, error) {
	if c.in.Len() == 0 {
		c.in.Reset(c.replies)
	}
	return c.in.Read(p)
}

func (c *replyConn) Write(p []byte) (int, error) { return len(p), nil }
func (c *replyConn) SetDeadline(time.Time) error { return nil }
func (c *replyConn) Close() error                { return nil }

// BenchmarkClient sends one message per op on a connection that stays open.
func BenchmarkClient(b *testing.B) {
	for _, recipients := range []int{1, 100} {
		b.Run(fmt.Sprintf("%drecipients", recipients), func(b *testing.B) {
			conn := &replyConn{
				replies: "250 2.1.0 Ok\r\n" + strings.Repeat("250 2.1.5 Ok\r\n", recipients) +
					"354 Go ahead\r\n250 2.0.0 Ok: queued\r\n",
			}
			conn.in.Reset("220 localhost\r\n250-localhost\r\n250-SIZE 26214400\r\n250 8BITMIME\r\n")
			c := smtp.NewClient(conn)
			if err := c.Hello("localhost"); err != nil {
				b.Fatal(err)
			}
			body := []byte("Subject: hi\r\n\r\nhello\r\n")

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := c.Mail("sender@example.org", nil); err != nil {
					b.Fatal(err)
				}
				for j := 0; j < recipients; j++ {
					if err := c.Rcpt("recipient@example.com", nil); err != nil {
						b.Fatal(err)
					}
				}
				w, err := c.Data()
				if err != nil {
					b.Fatal(err)
				}
				if _, err := w.Write(body); err != nil {
					b.Fatal(err)
				}
				if err := w.Close(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
