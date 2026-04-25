package app

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"

	"github.com/NullLatency/flow-driver/internal/config"
	"github.com/NullLatency/flow-driver/internal/httpclient"
	"github.com/NullLatency/flow-driver/internal/httpproxy"
	"github.com/NullLatency/flow-driver/internal/storage"
	"github.com/NullLatency/flow-driver/internal/transport"
	"github.com/things-go/go-socks5"
	"github.com/things-go/go-socks5/statute"
)

func generateSessionID() string {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		log.Printf("Warning: CSPRNG error: %v", err)
	}
	return hex.EncodeToString(b)
}

// InitBackend creates and authenticates the storage backend based on config.
func InitBackend(ctx context.Context, cfg *config.AppConfig, gcPath string) (storage.Backend, error) {
	var backend storage.Backend
	var err error

	if cfg.StorageType == "google" {
		customHTTPClient := httpclient.NewCustomClient(cfg.Transport)
		backend = storage.NewGoogleBackend(customHTTPClient, gcPath, cfg.GoogleFolderID)
	} else {
		backend, err = storage.NewLocalBackend(cfg.LocalDir)
		if err != nil {
			return nil, fmt.Errorf("failed to init local storage: %w", err)
		}
	}

	if err := backend.Login(ctx); err != nil {
		return nil, fmt.Errorf("backend login failed: %w", err)
	}

	return backend, nil
}

// EnsureFolder auto-discovers or creates the Google Drive folder if needed,
// and saves the folder ID back to the config file.
func EnsureFolder(ctx context.Context, cfg *config.AppConfig, backend storage.Backend, configPath string) error {
	if cfg.StorageType != "google" || cfg.GoogleFolderID != "" {
		return nil
	}

	log.Println("Zero-Config: Searching for existing Google Drive folder 'Flow-Data'...")
	folderID, err := backend.FindFolder(ctx, "Flow-Data")
	if err != nil {
		return fmt.Errorf("failed to search for folder: %w", err)
	}

	if folderID == "" {
		log.Println("Zero-Config: 'Flow-Data' not found. Creating new folder...")
		folderID, err = backend.CreateFolder(ctx, "Flow-Data")
		if err != nil {
			return fmt.Errorf("failed to auto-create folder: %w", err)
		}
	} else {
		log.Printf("Zero-Config: Found existing folder with ID %s", folderID)
	}

	cfg.GoogleFolderID = folderID
	if err := cfg.Save(configPath); err != nil {
		log.Printf("Warning: Failed to save folder ID to %s: %v", configPath, err)
	} else {
		log.Printf("Zero-Config: Config updated with folder ID %s", folderID)
	}
	return nil
}

// rawResolver prevents DNS leaks by returning nil for all lookups.
type rawResolver struct{}

func (rawResolver) Resolve(ctx context.Context, name string) (context.Context, net.IP, error) {
	return ctx, nil, nil
}

// RunClient starts the client (SOCKS5 + optional HTTP proxy) and blocks until ctx is cancelled.
func RunClient(ctx context.Context, cfg *config.AppConfig, engine *transport.Engine) error {
	listenAddr := cfg.ListenAddr
	if listenAddr == "" {
		listenAddr = "127.0.0.1:1080"
	}

	server := socks5.NewServer(
		socks5.WithDial(func(dc context.Context, network, addr string) (net.Conn, error) {
			sessionID := generateSessionID()

			host, port, err := net.SplitHostPort(addr)
			if err == nil {
				if net.ParseIP(host) != nil {
					log.Printf("New covert session %s targeting RAW IP %s:%s (Warning: Local DNS Leak?)", sessionID, host, port)
				} else {
					log.Printf("New covert session %s targeting SECURE DOMAIN %s:%s", sessionID, host, port)
				}
			} else {
				log.Printf("New covert session %s targeting %s", sessionID, addr)
			}

			session := transport.NewSession(sessionID)
			session.TargetAddr = addr
			engine.AddSession(session)
			session.EnqueueTx(nil)

			return transport.NewVirtualConn(session, engine), nil
		}),
		socks5.WithAssociateHandle(func(ctx context.Context, w io.Writer, req *socks5.Request) error {
			socks5.SendReply(w, statute.RepCommandNotSupported, nil)
			return fmt.Errorf("covert UDP not supported")
		}),
		socks5.WithResolver(rawResolver{}),
	)

	log.Printf("Listening for SOCKS5 on %s...", listenAddr)

	go func() {
		if err := server.ListenAndServe("tcp", listenAddr); err != nil {
			select {
			case <-ctx.Done():
			default:
				log.Printf("SOCKS5 server error: %v", err)
			}
		}
	}()

	// Start HTTP/HTTPS proxy if configured
	if cfg.HTTPListenAddr != "" {
		hp := httpproxy.New(engine, cfg.HTTPListenAddr)
		go func() {
			if err := hp.ListenAndServe(ctx); err != nil {
				select {
				case <-ctx.Done():
				default:
					log.Printf("HTTP proxy error: %v", err)
				}
			}
		}()
	}

	return nil
}

// RunServer starts the server and blocks until ctx is cancelled.
func RunServer(ctx context.Context, cfg *config.AppConfig, engine *transport.Engine) {
	engine.OnNewSession = func(sessionID, targetAddr string, session *transport.Session) {
		log.Printf("Server received new session %s destined for %s", sessionID, targetAddr)
		go handleServerConn(sessionID, targetAddr, session, engine)
	}
}

func handleServerConn(sessionID, targetAddr string, session *transport.Session, engine *transport.Engine) {
	defer engine.RemoveSession(sessionID)

	conn, err := net.Dial("tcp", targetAddr)
	if err != nil {
		log.Printf("Dial error to %s: %v", targetAddr, err)
		return
	}
	defer conn.Close()

	errCh := make(chan error, 2)

	go func() {
		buf := make([]byte, 4096)
		for {
			n, err := conn.Read(buf)
			if n > 0 {
				session.EnqueueTx(buf[:n])
			}
			if err != nil {
				errCh <- err
				return
			}
		}
	}()

	go func() {
		for {
			data, ok := <-session.RxChan
			if !ok {
				errCh <- fmt.Errorf("session closed by remote")
				return
			}
			if len(data) > 0 {
				if _, err := conn.Write(data); err != nil {
					errCh <- err
					return
				}
			}
		}
	}()

	<-errCh
}

// WaitForSignal blocks until SIGINT or SIGTERM is received.
func WaitForSignal() {
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh
}
