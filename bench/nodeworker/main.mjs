// Runs jobs with the Node version of Exyron, as a user would who changes no setting. goworker does the
// same with the Go version, and its source says what is read and printed.
import { createHash } from 'node:crypto'
import { createInterface } from 'node:readline'
import { Exyron } from '@exyron/core'
import { redis } from '@exyron/backend-redis'

const [prefix, kind, slots] = process.argv.slice(2)

let ran = 0
const waits = []

const kinds = {
  nothing: () => async () => { ran++ },

  hash: () => {
    const block = Buffer.alloc(1 << 20)
    for (let i = 0; i < block.length; i++) block[i] = i % 251
    return async () => {
      ran++
      return createHash('sha256').update(block).digest('hex')
    }
  },

  clock: () => async ({ job }) => {
    const now = Number(process.hrtime.bigint())
    ran++
    waits.push(now - job.payload.at)
  },
}

const q = new Exyron()
q.use(redis({ url: process.env.EXYRON_REDIS_URL, keyPrefix: prefix }))
q.handle('work', kinds[kind]())
await q.start()
console.log('ready')

let started = false
for await (const _ of createInterface({ input: process.stdin })) {
  if (!started) q.startWorker('work', { concurrency: Number(slots) })
  started = true
}

const { errors, timedOut, stranded } = await q.stop()
if (errors.length + timedOut + stranded > 0) {
  console.error('nodeworker: the worker did not stop cleanly', { errors, timedOut, stranded })
  process.exitCode = 1
}
console.log(JSON.stringify({ ran, waits }))
