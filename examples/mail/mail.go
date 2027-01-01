// Package mail has the task that the two programs in its folders share. enqueue adds jobs, and
// worker runs them.
package mail

import exyron "github.com/DragonUncaged/exyron-go"

// Message is the input of a job. Redis keeps it as JSON.
type Message struct {
	To      string `json:"to"`
	Subject string `json:"subject"`
}

// Send is the task. Its jobs wait in the queue "mail.send" and may run up to 5 times each.
var Send = exyron.NewTask[Message, exyron.None]("mail.send", exyron.MaxAttempts(5)) //nolint:gochecknoglobals // a task never changes
