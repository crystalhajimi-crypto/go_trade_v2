package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/m08"
)

func main() {
	if e := run(); e != nil {
		fmt.Fprintln(os.Stderr, e)
		os.Exit(1)
	}
}
func run() error {
	addr := flag.String("listen", "127.0.0.1:8078", "local loopback address")
	db := flag.String("state", "", "dedicated M08 SQLite file (required)")
	binary := flag.String("m01-exe", "", "absolute path to separately built approved M01 CLI")
	runtime := flag.String("m01-runtime", "", "absolute path to existing approved M01 runtime")
	origin := flag.String("web-origin", "", "exact loopback M09 origin; empty for same-origin requests without Origin")
	live := flag.Bool("allow-live", false, "allow delegated M01 live worker controls; confirm no other collectors are writing")
	flag.Parse()
	if *db == "" || flag.NArg() != 0 {
		return fmt.Errorf("-state is required")
	}
	token := os.Getenv("GOTRADE_M08_TOKEN")
	if len(token) < 32 {
		return fmt.Errorf("GOTRADE_M08_TOKEN must contain at least 32 characters")
	}
	host, _, e := net.SplitHostPort(*addr)
	if e != nil || net.ParseIP(host) == nil || !net.ParseIP(host).IsLoopback() {
		return fmt.Errorf("listen must be an IP loopback address")
	}
	if *origin != "" {
		u, e := url.Parse(*origin)
		if e != nil || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" || (u.Scheme != "http" && u.Scheme != "https") || (u.Hostname() != "localhost" && (net.ParseIP(u.Hostname()) == nil || !net.ParseIP(u.Hostname()).IsLoopback())) {
			return fmt.Errorf("web origin must be an exact loopback origin")
		}
	}
	if (*binary == "") != (*runtime == "") {
		return fmt.Errorf("both M01 paths are required")
	}
	var runner m08.Runner
	if *binary != "" {
		if !filepath.IsAbs(*binary) || !filepath.IsAbs(*runtime) {
			return fmt.Errorf("M01 paths must be absolute")
		}
		for _, p := range []string{*binary, *runtime} {
			st, e := os.Stat(p)
			if e != nil || !st.Mode().IsRegular() {
				return fmt.Errorf("M01 input unavailable")
			}
		}
		runner = m08.CLI{Binary: *binary, Runtime: *runtime}
	}
	if *live && runner == nil {
		return fmt.Errorf("live collection requires M01 configuration")
	}
	state, e := filepath.Abs(*db)
	if e != nil {
		return e
	}
	if *runtime != "" {
		a, _ := os.Stat(state)
		b, _ := os.Stat(*runtime)
		if a != nil && b != nil && os.SameFile(a, b) {
			return fmt.Errorf("M08 state must be separate")
		}
	}
	lock, e := os.OpenFile(state+".m08-lock", os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if e != nil {
		return fmt.Errorf("state lock exists or cannot be acquired; confirm no M08 process before manual lock removal")
	}
	fmt.Fprintln(lock, os.Getpid())
	lock.Close()
	defer os.Remove(state + ".m08-lock")
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	store, e := m08.OpenStore(ctx, state)
	if e != nil {
		return e
	}
	defer store.Close()
	collector := m08.NewCollector(runner, store, *runtime)
	svc := m08.NewServer(ctx, store, collector, token, *origin, *live)
	srv := &http.Server{Addr: *addr, Handler: svc.Handler(), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second, IdleTimeout: 60 * time.Second, MaxHeaderBytes: 16384}
	listener, e := net.Listen("tcp", *addr)
	if e != nil {
		return e
	}
	done := make(chan struct{})
	go func() { defer close(done); collector.Loop(ctx, 15*time.Second) }()
	quit := make(chan error, 1)
	go func() { quit <- srv.Serve(listener) }()
	fmt.Printf("M08 local backend: http://%s (real trading disabled)\n", listener.Addr())
	select {
	case e = <-quit:
		stop()
	case <-ctx.Done():
	}
	shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdown)
	_ = srv.Close()
	<-done
	svc.Wait()
	if errors.Is(e, http.ErrServerClosed) {
		return nil
	}
	return e
}
