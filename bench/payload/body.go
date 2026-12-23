// Package payload defines the body shared by the preflight and origin.
package payload

import "strings"

const Size = 1024
const Host = "bench.example.test"

// Protocol maps each route prefix to the request protocol observed at the origin.
var Protocol = map[string]string{"h1": "HTTP/1.1", "h2": "HTTP/2.0"}

// Body ties every byte of a response to the trial ID.
func Body(id string) string {
	return strings.Repeat(id, Size/len(id)+1)[:Size]
}
