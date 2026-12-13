// Package payload defines the wire contract shared by the client and origin.
package payload

import "strings"

const Size = 1024
const Host = "bench.example.test"

// Body ties every byte of a response to the logical request.
func Body(id string) string {
	return strings.Repeat(id, Size/len(id)+1)[:Size]
}
