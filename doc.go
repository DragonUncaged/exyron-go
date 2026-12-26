// Package exyron will be a job queue that shares its queues with the Node
// version of Exyron: a job added by one can be run by the other.
//
// It can run jobs, but only within one program so far, because the only store is one in
// memory. What exists is
//
//   - the job itself: [Job] and [NewJob], the rules for what may be added
//     ([Job.Validate] and [CheckQueue]), and the errors with which a handler decides
//     what happens after a run ([Permanent] and [RetryAfter]);
//   - [Worker], which takes jobs from a store, runs a [Handler] for each and stores the
//     outcome, with an [Event] for what happens;
//   - [Storage], which says what a store of jobs has to do, with the optional parts
//     [Pauser] and [Waiter];
//   - the package memstore, a store in memory for tests;
//   - the package storagetest, which checks a store of your own.
//
// A job runs at least once, and in some cases more than once. [Worker] says when, and what a
// handler has to do about it.
//
// There is no client yet, so jobs are added with the Enqueue method of the store. Handlers take
// and return JSON, not types of your own. There is no store that shares its jobs with another
// program: none for Redis, PostgreSQL or SQLite.
package exyron
