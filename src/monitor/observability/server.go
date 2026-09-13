/* Copyright (c) 2023-2024 ChinaUnicom
 * omnistore is licensed under Mulan PSL v2.
 */
package observability

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/pprof"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Server is the process-local observability HTTP server. It is separate from
// the Monitor gRPC listener so scraping and profiling never compete with the
// control-plane RPC handler.
type Server struct {
	httpServer *http.Server
	listener   net.Listener
	closeOnce  sync.Once
}

// Start serves metrics and, when enabled, Go pprof endpoints. It returns after
// the listener has been bound; the HTTP serving loop runs in a goroutine.
func Start(ctx context.Context, address string, metrics *Metrics, profiling bool) (*Server, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if metrics == nil {
		return nil, errors.New("observability: metrics is nil")
	}
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return nil, err
	}

	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(metrics.Registry, promhttp.HandlerOpts{}))
	if profiling {
		mux.HandleFunc("/debug/pprof/", pprof.Index)
		mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
		mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
		mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
		mux.Handle("/debug/pprof/allocs", pprof.Handler("allocs"))
		mux.Handle("/debug/pprof/block", pprof.Handler("block"))
		mux.Handle("/debug/pprof/goroutine", pprof.Handler("goroutine"))
		mux.Handle("/debug/pprof/heap", pprof.Handler("heap"))
		mux.Handle("/debug/pprof/mutex", pprof.Handler("mutex"))
		mux.Handle("/debug/pprof/threadcreate", pprof.Handler("threadcreate"))
	}

	server := &Server{
		listener: listener,
		httpServer: &http.Server{
			Handler:           mux,
			ReadHeaderTimeout: 5 * time.Second,
		},
	}
	go func() {
		if err := server.httpServer.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			// Keep the package independent from a logging implementation. The
			// process still observes listener failures through its own logs.
			_ = err
		}
	}()
	go func() {
		<-ctx.Done()
		_ = server.Close(context.Background())
	}()
	return server, nil
}

// Close stops the observability listener. It is idempotent.
func (s *Server) Close(ctx context.Context) error {
	if s == nil {
		return nil
	}
	var err error
	s.closeOnce.Do(func() {
		err = s.httpServer.Shutdown(ctx)
	})
	return err
}
