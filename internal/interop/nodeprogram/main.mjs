// Adds and runs jobs with the Node version of Exyron, as the test beside it says. goprogram does the
// same with the Go version, and its source describes the commands and the lines that are printed.
import { createInterface } from 'node:readline'
import { setTimeout as sleep } from 'node:timers/promises'
import { Exyron } from '@exyron/core'
import { redis } from '@exyron/backend-redis'

const queue = 'work'

const print = message => process.stdout.write(`${JSON.stringify(message)}\n`)

const q = new Exyron()
q.use(redis({ url: process.env.EXYRON_REDIS_URL, keyPrefix: process.argv[2] }))

// The test waits for the first two. The others are for whoever looks into a test that failed.
q.events.on('queue:paused', () => print({ queue: 'paused' }))
q.events.on('queue:resumed', () => print({ queue: 'resumed' }))
for (const type of ['job:completed', 'job:retry', 'job:dead', 'job:failed', 'job:recovered', 'job:storage-error', 'queue:fetch-error']) {
  q.events.on(type, event => console.error(type, event.data))
}

const item = ({ name, payload, priority, delay, attempts, backoff, timeout }) => ({
  name,
  payload,
  opts: {
    queue,
    priority,
    timeout,
    runAt: delay ? new Date(Date.now() + delay) : undefined,
    ...(attempts && { maxRetries: attempts, backoff: 'fixed', backoffBase: backoff, backoffJitter: false }),
  },
})

const commands = {
  async add({ jobs }) {
    const items = jobs.map(item)
    if (items.length > 1) return { ids: await q.enqueueBulk(items) }
    const [{ name, payload, opts }] = items
    return { ids: [await q.enqueue(name, payload, opts)] }
  },

  async read({ ids }) {
    const jobs = []
    for (const id of ids) {
      const job = await q.getExposed('backend').getJob(id)
      if (!job) throw new Error(`there is no job ${id}`)
      const { status, attempt, result, error } = job
      jobs.push({ id: job.id, status, attempt, result, error: error?.message, retryable: error?.retryable })
    }
    return { jobs }
  },

  async work({ work: { slots, wait, fail, hang } }) {
    const handler = async ({ job: { id, name, attempt, payload } }) => {
      print({ run: { id, attempt, payload } })
      if (fail) throw new Error(fail)
      if (hang) await new Promise(() => {})
      if (wait) await sleep(wait)
      return name === 'silent' ? undefined : payload
    }
    for (const name of ['echo', 'typed', 'silent']) q.handle(name, handler)
    q.startWorker(queue, { concurrency: slots })
  },

  async pause() { await q.pause(queue) },
  async resume() { await q.resume(queue) },
  async paused() { return { paused: await q.isPaused(queue) } },
}

await q.start()
print({ reply: {} }) // the program is ready
for await (const line of createInterface({ input: process.stdin })) {
  const command = JSON.parse(line)
  try {
    print({ reply: await commands[command.do](command) ?? {} })
  } catch (error) {
    print({ reply: { error: String(error) } })
  }
}

const { errors, timedOut, stranded } = await q.stop({ timeout: 5000 })
if (errors.length + timedOut + stranded > 0) console.error('the program did not stop cleanly', { errors, timedOut, stranded })
process.exit(errors.length + timedOut + stranded > 0 ? 1 : 0)
