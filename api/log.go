// Package api holds the types shared by the Deployagram Go packages. They mirror the Java
// deployagram-api module and the Node @deployagram/api package.
package api

// Log is one recorded interaction, such as an HTTP call. All fields are strings, as in the JSON
// the Collector reads. An empty Timestamp is omitted, so the Collector sets it.
type Log struct {
	Timestamp string `json:"timestamp,omitempty"`
	Protocol  string `json:"protocol"`
	Source    string `json:"source"`
	Target    string `json:"target"`
	Message   string `json:"message"`
	Body      string `json:"body"`
}
