// Command origin serves an uncached, per-request response over HTTP/1.1.
package main

import (
	"fmt"
	"io"
	"log"
	"net/http"
	"sync/atomic"

	"github.com/weiche-io/weiche/bench/payload"
)

func main() {
	var attempts atomic.Uint64
	http.HandleFunc("GET /attempts", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, attempts.Load())
	})
	http.HandleFunc("POST /echo/{id}", func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		data, err := io.ReadAll(io.LimitReader(r.Body, 2))
		id := r.PathValue("id")
		if err != nil || string(data) != "!" || len(id) > 96 {
			http.Error(w, "bad probe", 400)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Bench-Origin", "echo")
		w.Header().Set("X-Bench-Upstream", r.Proto)
		io.WriteString(w, payload.Body(id))
	})
	log.Fatal(http.ListenAndServe(":8080", nil))
}
