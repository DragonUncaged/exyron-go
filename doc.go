// Package exyron will be a job queue that shares its queues with the Node
// version of Exyron: a job added by one can be run by the other.
//
// What exists is
//
//   - [Task], which binds the name of a job to the types of its input and its result, and to
//     options such as [Delay] and [MaxAttempts]. Its method Call adds a job and waits for the
//     result, and Await waits for a job that was added before;
//   - [Client], which adds jobs, reads them, waits for them and pauses queues, with an
//     [EnqueueMiddleware] around adding;
//   - [Worker], which takes jobs from a store, runs a handler for each and stores the outcome.
//     [Handle] gives it an ordinary function with types of your own. A [Middleware] goes around the
//     handlers, and an [Event] tells what happens. The errors [Permanent] and [RetryAfter] let a
//     handler decide what follows a run;
//   - the job itself: [Job], with the rules for what may be added ([Job.Validate] and
//     [CheckQueue]);
//   - [Storage], which says what a store of jobs has to do, with the optional parts
//     [Pauser], [Waiter], [CompleteClaimer] and [JobWaiter];
//   - the package memstore, a store in memory for tests;
//   - the package redisstore, a store in Redis, which is a module of its own;
//   - the package rpc, a gRPC server through which a program in any language adds jobs, waits
//     for their results and runs jobs, which is a module of its own too;
//   - the package storagetest, which checks a store of your own.
//
// A job runs at least once, and in some cases more than once. [Worker] says when, and what a
// handler has to do about it.
//
// There is no store for PostgreSQL or SQLite yet.
package exyron
