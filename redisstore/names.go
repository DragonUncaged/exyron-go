package redisstore

import "sync"

// queuesKept is for how many queues the names are kept. A program can use a queue for each of its
// users, and most need just a few.
const queuesKept = 1000

// names are the names of the keys, see "Redis keys" in spec/FORMAT.md. Every call needs several, so
// they are made once.
type names struct {
	prefix                                                           string // of all keys
	jobPrefix, scheduled, scheduledSeq, queues, paused, formatMarker string

	mu     sync.Mutex
	queued map[string]*queueNames
}

// queueNames are the names of the keys of one queue. Nobody may change the lists.
type queueNames struct {
	ready, priority, seq, active, processing string
	enqueueJobs, claimJobs                   []string // what these scripts take
}

func newNames(prefix string) *names {
	return &names{
		prefix:       prefix,
		jobPrefix:    prefix + "job:",
		scheduled:    prefix + "scheduled",
		scheduledSeq: prefix + "scheduled-seq",
		queues:       prefix + "queues",
		paused:       prefix + "paused",
		formatMarker: prefix + "format",
		queued:       map[string]*queueNames{},
	}
}

func (n *names) job(id string) string { return n.jobPrefix + id }

func (n *names) of(queue string) *queueNames {
	n.mu.Lock()
	defer n.mu.Unlock()
	if q := n.queued[queue]; q != nil {
		return q
	}
	start := n.prefix + queue
	q := &queueNames{
		ready:      start + ":ready",
		priority:   start + ":priority",
		seq:        start + ":seq",
		active:     start + ":active",
		processing: start + ":processing",
	}
	q.enqueueJobs = []string{n.jobPrefix, q.seq, q.ready, q.priority, n.queues}
	q.claimJobs = []string{q.ready, q.active, n.jobPrefix, q.priority, n.paused}
	if len(n.queued) == queuesKept {
		clear(n.queued)
	}
	n.queued[queue] = q
	return q
}
