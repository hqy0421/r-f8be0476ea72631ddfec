package main

import (
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"sync/atomic"
	"time"
)

func main() {
	var address, name string
	flag.StringVar(&address, "listen", ":18081", "listen address")
	flag.StringVar(&name, "name", "fixture", "service name")
	flag.Parse()
	var healthy atomic.Bool
	healthy.Store(true)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		if !healthy.Load() {
			http.Error(w, "unhealthy", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"service":%q,"status":"ok"}`+"\n", name)
	})
	mux.HandleFunc("PUT /healthz", func(w http.ResponseWriter, r *http.Request) {
		healthy.Store(r.URL.Query().Get("healthy") != "false")
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, "%s:%s\n", name, time.Now().UTC().Format(time.RFC3339Nano))
	})
	server := &http.Server{Addr: address, Handler: mux, ReadHeaderTimeout: 3 * time.Second}
	log.Printf("fixture %s listening on %s pid=%d", name, address, os.Getpid())
	log.Fatal(server.ListenAndServe())
}
