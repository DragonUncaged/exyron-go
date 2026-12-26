// Package exyron will be a job queue that shares its queues with the Node
// version of Exyron: a job added by one can be run by the other.
//
// It cannot run jobs yet. What exists is
//
//   - the job itself: [Job] and [NewJob], the rules for what may be added
//     ([Job.Validate] and [CheckQueue]), and the errors with which a handler decides
//     what happens after a run ([Permanent] and [RetryAfter]);
//   - [Storage], which says what a store of jobs has to do, with the optional parts
//     [Pauser] and [Waiter];
//   - the package memstore, a store in memory for tests;
//   - the package storagetest, which checks a store of your own.
//
// There is no client and no worker, and no store that shares its jobs with another
// program: none for Redis, PostgreSQL or SQLite.
package exyron
