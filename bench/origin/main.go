// Command origin serves the same uncached response over HTTP/1.1 and h2c.
package main

import (
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"sync/atomic"

	"github.com/weiche-io/weiche/bench/payload"
)

func main() {
	var attempts atomic.Uint64
	http.HandleFunc("GET /attempts", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, attempts.Load())
	})
	http.HandleFunc("POST /{upstream}/echo/{id}", func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		w.Header().Set("X-Bench-Upstream", r.Proto)
		// h2load records status only. Reject protocol fallback even after preflight.
		if r.Proto != payload.Protocol[r.PathValue("upstream")] {
			http.Error(w, "wrong upstream protocol", http.StatusHTTPVersionNotSupported)
			return
		}
		data, err := io.ReadAll(io.LimitReader(r.Body, 2))
		id := r.PathValue("id")
		if err != nil || string(data) != "!" || len(id) > 96 {
			http.Error(w, "bad probe", 400)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Bench-Origin", "echo")
		io.WriteString(w, payload.Body(id))
	})

	// Separate destinations keep one protocol's TIME_WAIT sockets out of the
	// other's port space. Bind h2c before exposing the HTTP/1.1 readiness port.
	listener, err := net.Listen("tcp", ":8081")
	if err != nil {
		log.Fatal(err)
	}
	// Parse either protocol so even a fallback reaches the 505 check.
	var protocols http.Protocols
	protocols.SetHTTP1(true)
	protocols.SetUnencryptedHTTP2(true)
	server := http.Server{Addr: ":8080", Protocols: &protocols}
	go func() { log.Fatal(server.Serve(listener)) }()
	log.Fatal(server.ListenAndServe())
}
