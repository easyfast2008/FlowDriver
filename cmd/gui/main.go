package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sync"

	"fyne.io/fyne/v2"
	fyne_app "fyne.io/fyne/v2/app"
	"fyne.io/fyne/v2/container"
	"fyne.io/fyne/v2/dialog"
	"fyne.io/fyne/v2/layout"
	"fyne.io/fyne/v2/widget"

	"github.com/NullLatency/flow-driver/internal/app"
	"github.com/NullLatency/flow-driver/internal/config"
	"github.com/NullLatency/flow-driver/internal/transport"
)

func generateSessionID() string {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		log.Printf("Warning: CSPRNG error: %v", err)
	}
	return hex.EncodeToString(b)
}

// logWriter captures log output for the GUI.
type logWriter struct {
	mu  sync.Mutex
	buf bytes.Buffer
	cb  func(string) // callback on new log line
}

func (w *logWriter) Write(p []byte) (n int, err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	n, err = w.buf.Write(p)
	if w.cb != nil {
		w.cb(string(p))
	}
	return
}

func execDir() string {
	exe, err := os.Executable()
	if err != nil {
		return "."
	}
	return filepath.Dir(exe)
}

func main() {
	a := fyne_app.New()
	a.Settings().SetTheme(&flowTheme{})
	w := a.NewWindow("Flow Driver")
	w.Resize(fyne.NewSize(700, 620))

	// State
	var (
		ctx    context.Context
		cancel context.CancelFunc
		running  bool
		mu       sync.Mutex
	)
	_ = ctx

	// --- Log area ---
	logText := widget.NewMultiLineEntry()
	logText.Wrapping = fyne.TextWrapWord
	logText.Disable()

	lw := &logWriter{}
	log.SetOutput(lw)
	log.SetFlags(log.Ltime)

	// --- Mode selector ---
	modeSelect := widget.NewRadioGroup([]string{"Client", "Server"}, nil)
	modeSelect.Horizontal = true
	modeSelect.SetSelected("Client")

	// --- Config fields ---
	socksAddr := widget.NewEntry()
	socksAddr.SetPlaceHolder("127.0.0.1:1080")
	socksAddr.SetText("127.0.0.1:1080")

	httpAddr := widget.NewEntry()
	httpAddr.SetPlaceHolder("127.0.0.1:8080")
	httpAddr.SetText("127.0.0.1:8080")

	storageType := widget.NewSelect([]string{"google", "local"}, nil)
	storageType.SetSelected("google")

	folderID := widget.NewEntry()
	folderID.SetPlaceHolder("Google Drive Folder ID (leave empty for auto)")

	localDir := widget.NewEntry()
	localDir.SetPlaceHolder("/tmp/flow-data")

	refreshRate := widget.NewEntry()
	refreshRate.SetText("200")

	flushRate := widget.NewEntry()
	flushRate.SetText("300")

	// Transport fields
	targetIP := widget.NewEntry()
	targetIP.SetPlaceHolder("216.239.38.120:443")
	targetIP.SetText("216.239.38.120:443")

	sniField := widget.NewEntry()
	sniField.SetPlaceHolder("google.com")
	sniField.SetText("google.com")

	hostHeader := widget.NewEntry()
	hostHeader.SetPlaceHolder("www.googleapis.com")
	hostHeader.SetText("www.googleapis.com")

	insecureCheck := widget.NewCheck("Insecure Skip Verify", nil)

	credPath := widget.NewEntry()
	credPath.SetPlaceHolder("credentials.json")
	credPath.SetText("credentials.json")

	browseBtn := widget.NewButton("Browse...", func() {
		fd := dialog.NewFileOpen(func(reader fyne.URIReadCloser, err error) {
			if err != nil || reader == nil {
				return
			}
			credPath.SetText(reader.URI().Path())
			reader.Close()
		}, w)
		fd.Show()
	})

	// --- Client-only fields container ---
	clientFields := container.NewVBox(
		container.New(layout.NewFormLayout(),
			widget.NewLabel("SOCKS5 Address:"), socksAddr,
			widget.NewLabel("HTTP Proxy Address:"), httpAddr,
		),
	)

	// --- Transport container ---
	transportFields := container.New(layout.NewFormLayout(),
		widget.NewLabel("Target IP:"), targetIP,
		widget.NewLabel("SNI:"), sniField,
		widget.NewLabel("Host Header:"), hostHeader,
	)

	// Show/hide client fields based on mode
	modeSelect.OnChanged = func(s string) {
		if s == "Server" {
			clientFields.Hide()
		} else {
			clientFields.Show()
		}
	}

	// --- Status label ---
	statusLabel := widget.NewLabel("Status: Stopped")

	// --- Buttons ---
	var startBtn, stopBtn *widget.Button

	startBtn = widget.NewButton("Start", func() {
		mu.Lock()
		if running {
			mu.Unlock()
			return
		}
		mu.Unlock()

		logText.SetText("")

		// Build config
		cfg := &config.AppConfig{
			StorageType:    storageType.Selected,
			GoogleFolderID: folderID.Text,
			LocalDir:       localDir.Text,
		}

		if v := parseInt(refreshRate.Text); v > 0 {
			cfg.RefreshRateMs = v
		}
		if v := parseInt(flushRate.Text); v > 0 {
			cfg.FlushRateMs = v
		}

		isClient := modeSelect.Selected == "Client"
		if isClient {
			cfg.ListenAddr = socksAddr.Text
			cfg.HTTPListenAddr = httpAddr.Text
		}

		cfg.Transport.TargetIP = targetIP.Text
		cfg.Transport.SNI = sniField.Text
		cfg.Transport.HostHeader = hostHeader.Text
		cfg.Transport.InsecureSkipVerify = insecureCheck.Checked

		// Save config to exe directory
		configName := "client_config.json"
		if !isClient {
			configName = "server_config.json"
		}
		configPath := filepath.Join(execDir(), configName)
		if err := cfg.Save(configPath); err != nil {
			log.Printf("Warning: Could not save config: %v", err)
		} else {
			log.Printf("Config saved to %s", configPath)
		}

		gcPath := credPath.Text
		if gcPath == "" {
			gcPath = "credentials.json"
		}

		ctx, cancel = context.WithCancel(context.Background())

		go func() {
			backend, err := app.InitBackend(ctx, cfg, gcPath)
			if err != nil {
				log.Printf("ERROR: %v", err)
				mu.Lock()
				running = false
				mu.Unlock()
				statusLabel.SetText("Status: Error")
				return
			}

			if err := app.EnsureFolder(ctx, cfg, backend, configPath); err != nil {
				log.Printf("ERROR: %v", err)
				mu.Lock()
				running = false
				mu.Unlock()
				statusLabel.SetText("Status: Error")
				return
			}

			if isClient {
				cid := generateSessionID()[:8]
				engine := transport.NewEngine(backend, true, cid)
				if cfg.RefreshRateMs > 0 {
					engine.SetPollRate(cfg.RefreshRateMs)
				}
				if cfg.FlushRateMs > 0 {
					engine.SetFlushRate(cfg.FlushRateMs)
				}
				engine.Start(ctx)

				if err := app.RunClient(ctx, cfg, engine); err != nil {
					log.Printf("ERROR: %v", err)
					mu.Lock()
					running = false
					mu.Unlock()
					statusLabel.SetText("Status: Error")
					return
				}
				log.Println("Client running successfully.")
			} else {
				engine := transport.NewEngine(backend, false, "")
				if cfg.RefreshRateMs > 0 {
					engine.SetPollRate(cfg.RefreshRateMs)
				}
				if cfg.FlushRateMs > 0 {
					engine.SetFlushRate(cfg.FlushRateMs)
				}
				app.RunServer(ctx, cfg, engine)
				engine.Start(ctx)
				log.Println("Server running successfully.")
			}
		}()

		mu.Lock()
		running = true
		mu.Unlock()
		statusLabel.SetText("Status: Running")
		startBtn.Disable()
		stopBtn.Enable()
	})

	stopBtn = widget.NewButton("Stop", func() {
		mu.Lock()
		if !running {
			mu.Unlock()
			return
		}
		mu.Unlock()

		if cancel != nil {
			cancel()
		}
		mu.Lock()
		running = false
		mu.Unlock()
		statusLabel.SetText("Status: Stopped")
		startBtn.Enable()
		stopBtn.Disable()
		log.Println("Stopped.")
	})
	stopBtn.Disable()

	// Wire up log callback to update the text widget
	lw.cb = func(line string) {
		logText.SetText(logText.Text + line)
		logText.CursorRow = len(logText.Text)
	}

	// --- Load saved config on startup ---
	go func() {
		for _, name := range []string{"client_config.json", "server_config.json"} {
			p := filepath.Join(execDir(), name)
			if cfg, err := config.Load(p); err == nil {
				loadConfigIntoUI(cfg, socksAddr, httpAddr, storageType, folderID, localDir,
					refreshRate, flushRate, targetIP, sniField, hostHeader, insecureCheck)
				if name == "server_config.json" {
					modeSelect.SetSelected("Server")
				}
				log.Printf("Loaded config from %s", p)
				break
			}
		}
	}()

	// --- Layout ---
	configForm := container.NewVBox(
		widget.NewLabelWithStyle("Mode", fyne.TextAlignLeading, fyne.TextStyle{Bold: true}),
		modeSelect,
		widget.NewSeparator(),
		clientFields,
		container.New(layout.NewFormLayout(),
			widget.NewLabel("Storage Type:"), storageType,
			widget.NewLabel("Google Folder ID:"), folderID,
			widget.NewLabel("Local Directory:"), localDir,
			widget.NewLabel("Poll Rate (ms):"), refreshRate,
			widget.NewLabel("Flush Rate (ms):"), flushRate,
		),
		widget.NewSeparator(),
		widget.NewLabelWithStyle("Transport (DPI Evasion)", fyne.TextAlignLeading, fyne.TextStyle{Bold: true}),
		transportFields,
		insecureCheck,
		widget.NewSeparator(),
		widget.NewLabelWithStyle("Google Credentials", fyne.TextAlignLeading, fyne.TextStyle{Bold: true}),
		container.NewBorder(nil, nil, nil, browseBtn, credPath),
	)

	buttons := container.NewHBox(startBtn, stopBtn, layout.NewSpacer(), statusLabel)

	logContainer := container.NewVBox(
		widget.NewLabelWithStyle("Logs", fyne.TextAlignLeading, fyne.TextStyle{Bold: true}),
	)

	scrollLog := container.NewScroll(logText)
	scrollLog.SetMinSize(fyne.NewSize(0, 180))

	content := container.NewBorder(
		container.NewVBox(configForm, widget.NewSeparator(), buttons),
		nil, nil, nil,
		container.NewBorder(logContainer, nil, nil, nil, scrollLog),
	)

	w.SetContent(content)
	w.ShowAndRun()
}

func parseInt(s string) int {
	var v int
	fmt.Sscanf(s, "%d", &v)
	return v
}

func loadConfigIntoUI(cfg *config.AppConfig, socksAddr, httpAddr *widget.Entry,
	storageType *widget.Select, folderID, localDir, refreshRate, flushRate,
	targetIP, sniField, hostHeader *widget.Entry, insecureCheck *widget.Check) {

	if cfg.ListenAddr != "" {
		socksAddr.SetText(cfg.ListenAddr)
	}
	if cfg.HTTPListenAddr != "" {
		httpAddr.SetText(cfg.HTTPListenAddr)
	}
	if cfg.StorageType != "" {
		storageType.SetSelected(cfg.StorageType)
	}
	if cfg.GoogleFolderID != "" {
		folderID.SetText(cfg.GoogleFolderID)
	}
	if cfg.LocalDir != "" {
		localDir.SetText(cfg.LocalDir)
	}
	if cfg.RefreshRateMs > 0 {
		refreshRate.SetText(fmt.Sprintf("%d", cfg.RefreshRateMs))
	}
	if cfg.FlushRateMs > 0 {
		flushRate.SetText(fmt.Sprintf("%d", cfg.FlushRateMs))
	}
	if cfg.Transport.TargetIP != "" {
		targetIP.SetText(cfg.Transport.TargetIP)
	}
	if cfg.Transport.SNI != "" {
		sniField.SetText(cfg.Transport.SNI)
	}
	if cfg.Transport.HostHeader != "" {
		hostHeader.SetText(cfg.Transport.HostHeader)
	}
	insecureCheck.SetChecked(cfg.Transport.InsecureSkipVerify)
}
