package smtp

import (
	"bufio"
	"bytes"
	"crypto/tls"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
)

// recordingBackend keeps the messages it accepts.
type recordingBackend struct {
	messages chan string
}

func (be recordingBackend) NewSession(*Conn) (Session, error) {
	return recordingSession{be}, nil
}

type recordingSession struct{ be recordingBackend }

func (recordingSession) Reset()                          {}
func (recordingSession) Logout() error                   { return nil }
func (recordingSession) Mail(string, *MailOptions) error { return nil }
func (recordingSession) Rcpt(string, *RcptOptions) error { return nil }

func (s recordingSession) Data(r io.Reader) error {
	b, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	s.be.messages <- string(b)
	return nil
}

// lockedBuffer is a buffer that a server can log to while a test reads it.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestServer_STARTTLS(t *testing.T) {
	cert, err := tls.X509KeyPair(localhostCert, localhostKey)
	if err != nil {
		t.Fatal(err)
	}
	var debug lockedBuffer
	be := recordingBackend{messages: make(chan string, 1)}
	s := NewServer(be)
	s.Domain = "localhost"
	s.TLSConfig = &tls.Config{Certificates: []tls.Certificate{cert}}
	s.Debug = &debug
	l := newLocalListener(t)
	go s.Serve(l)
	defer s.Close()

	conn, err := net.Dial("tcp", l.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	scanner := bufio.NewScanner(conn)
	expect := func(line string) {
		t.Helper()
		if !scanner.Scan() {
			t.Fatalf("connection closed, want %q: %v", line, scanner.Err())
		}
		if got := scanner.Text(); got != line {
			t.Fatalf("got %q, want %q", got, line)
		}
	}
	skipReply := func() {
		t.Helper()
		for scanner.Scan() {
			if strings.HasPrefix(scanner.Text(), "250 ") {
				return
			}
		}
		t.Fatalf("connection closed in a reply: %v", scanner.Err())
	}

	expect("220 localhost ESMTP Service Ready")
	io.WriteString(conn, "EHLO plain.example.org\r\n")
	skipReply()

	// Whatever comes with STARTTLS was not protected by TLS, so the server must
	// not act on it: https://www.kb.cert.org/vuls/id/555316
	io.WriteString(conn, "STARTTLS\r\nVRFY injected\r\n")
	expect("220 2.0.0 Ready to start TLS")

	tlsConn := tls.Client(conn, &tls.Config{InsecureSkipVerify: true})
	if err := tlsConn.Handshake(); err != nil {
		t.Fatal(err)
	}
	scanner = bufio.NewScanner(tlsConn)

	// The session starts over.
	io.WriteString(tlsConn, "MAIL FROM:<root@nsa.gov>\r\n")
	expect("502 5.5.1 Please introduce yourself first.")
	io.WriteString(tlsConn, "EHLO secure.example.org\r\n")
	expect("250-Hello secure.example.org")
	skipReply()

	io.WriteString(tlsConn, "MAIL FROM:<root@nsa.gov>\r\n")
	expect("250 2.0.0 Roger, accepting mail from <root@nsa.gov>")
	io.WriteString(tlsConn, "RCPT TO:<root@gchq.gov.uk>\r\n")
	expect("250 2.0.0 I'll make sure <root@gchq.gov.uk> gets this")
	io.WriteString(tlsConn, "DATA\r\n")
	expect("354 Go ahead. End your data with <CR><LF>.<CR><LF>")
	io.WriteString(tlsConn, "Hey <3\r\n.\r\n")
	expect("250 2.0.0 OK: queued")
	if got, want := <-be.messages, "Hey <3\r\n"; got != want {
		t.Errorf("got message %q, want %q", got, want)
	}

	// The log has both directions, from before and after the upgrade.
	log := debug.String()
	for _, want := range []string{
		"EHLO plain.example.org\r\n",
		"250-Hello plain.example.org\r\n",
		"EHLO secure.example.org\r\n",
		"250-Hello secure.example.org\r\n",
		"250 2.0.0 OK: queued\r\n",
	} {
		if !strings.Contains(log, want) {
			t.Errorf("the debug log lacks %q:\n%s", want, log)
		}
	}
}
