// Package exyron will be a job queue that shares its queues with the Node
// version of Exyron: a job added by one can be run by the other.
//
// It cannot add or run jobs yet. What exists is the job itself: [Job] and
// [NewJob], the rules for what may be added ([Job.Validate] and [CheckQueue]), and
// the errors with which a handler decides what happens after a run ([Permanent]
// and [RetryAfter]). There is no storage, no client and no worker.
package exyron
