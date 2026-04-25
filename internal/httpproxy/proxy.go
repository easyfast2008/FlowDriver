package httpproxy

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"strings"
	"sync"

	"github.com/NullLatency/flow-driver/internal/transport"
)

// Proxy implements an HTTP/HTTPS proxy that routes traffic through the transport engine.
// HTTPS is handled via the CONNECT method (tunneling).
// HTTP is handled by forwarding requests directly.
type Proxy struct {
	engine   *transport.Engine
	listener net.Listener
	addr     string
	wg       sync.WaitGroup
}

// New creates a new HTTP/HTTPS proxy.
func New(engine *transport.Engine, listenAddr string) *Proxy {
	return &Proxy{
		engine: engine,
		addr:   listenAddr,
	}
}

func generateSessionID() string {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		log.Printf("Warning: CSPRNG error: %v", err)
	}
	return hex.EncodeToString(b)
}

// ListenAndServe starts the HTTP proxy listener.
func (p *Proxy) ListenAndServe(ctx context.Context) error {
	var err error
	p.listener, err = net.Listen("tcp", p.addr)
	if err != nil {
		return fmt.Errorf("http proxy listen: %w", err)
	}
	log.Printf("HTTP/HTTPS proxy listening on %s", p.addr)

	go func() {
		<-ctx.Done()
		p.listener.Close()
	}()

	for {
		conn, err := p.listener.Accept()
		if err != nil {
			select {
			case <-ctx.Done():
				return nil
			default:
				log.Printf("http proxy accept error: %v", err)
				continue
			}
		}
		p.wg.Add(1)
		go func() {
			defer p.wg.Done()
			p.handleConn(ctx, conn)
		}()
	}
}

func (p *Proxy) handleConn(ctx context.Context, conn net.Conn) {
	defer conn.Close()

	br := bufio.NewReader(conn)
	req, err := http.ReadRequest(br)
	if err != nil {
		log.Printf("http proxy: failed to read request: %v", err)
		return
	}

	if req.Method == http.MethodConnect {
		p.handleConnect(ctx, conn, req)
	} else {
		p.handleHTTP(ctx, conn, br, req)
	}
}

// handleConnect handles HTTPS tunneling via the CONNECT method.
func (p *Proxy) handleConnect(ctx context.Context, conn net.Conn, req *http.Request) {
	targetAddr := req.Host
	if !strings.Contains(targetAddr, ":") {
		targetAddr += ":443"
	}

	sessionID := generateSessionID()
	log.Printf("HTTP CONNECT session %s -> %s", sessionID, targetAddr)

	session := transport.NewSession(sessionID)
	session.TargetAddr = targetAddr
	p.engine.AddSession(session)
	session.EnqueueTx(nil) // Signal remote to open TCP connection

	vconn := transport.NewVirtualConn(session, p.engine)

	// Send 200 Connection Established
	_, err := fmt.Fprint(conn, "HTTP/1.1 200 Connection Established\r\n\r\n")
	if err != nil {
		log.Printf("http proxy: failed to send 200: %v", err)
		vconn.Close()
		return
	}

	// Bidirectional relay
	relay(conn, vconn)
}

// handleHTTP handles plain HTTP requests by forwarding through the tunnel.
func (p *Proxy) handleHTTP(ctx context.Context, conn net.Conn, br *bufio.Reader, req *http.Request) {
	targetAddr := req.Host
	if !strings.Contains(targetAddr, ":") {
		targetAddr += ":80"
	}

	sessionID := generateSessionID()
	log.Printf("HTTP forward session %s -> %s %s", sessionID, req.Method, targetAddr)

	session := transport.NewSession(sessionID)
	session.TargetAddr = targetAddr
	p.engine.AddSession(session)
	session.EnqueueTx(nil) // Signal remote to open TCP connection

	vconn := transport.NewVirtualConn(session, p.engine)

	// Rewrite the request to use relative path (strip the host)
	if req.URL.Scheme != "" {
		req.URL.Scheme = ""
		req.URL.Host = ""
	}
	req.Header.Del("Proxy-Connection")
	req.Header.Del("Proxy-Authenticate")
	req.Header.Del("Proxy-Authorization")

	// Write the original request to the virtual connection
	if err := req.Write(vconn); err != nil {
		log.Printf("http proxy: failed to forward request: %v", err)
		vconn.Close()
		return
	}

	// Relay the response back and any further data
	relay(conn, vconn)
}

// relay copies data bidirectionally between two connections.
func relay(client net.Conn, remote *transport.VirtualConn) {
	done := make(chan struct{}, 2)

	go func() {
		io.Copy(remote, client)
		remote.Close()
		done <- struct{}{}
	}()

	go func() {
		io.Copy(client, remote)
		client.Close()
		done <- struct{}{}
	}()

	<-done
	<-done
}
