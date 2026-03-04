// Fan-out/fan-in pattern: distribute work across multiple goroutines,
// then collect results into a single channel.
// This is the CSP equivalent of a worker pool.

import { chan, go, merge, WaitGroup, CLOSED } from '../chan.js'

async function worker(id, jobs, results) {
  for await (const job of jobs) {
    // Simulate work
    await new Promise(r => setTimeout(r, Math.random() * 100))
    const result = `worker ${id} processed job ${job}`
    await results.send(result)
  }
}

// Create channels
const jobs = chan(10)    // buffered: producers don't block on every send
const results = chan(10)

// Spawn 3 workers (fan-out)
const wg = new WaitGroup()
for (let i = 0; i < 3; i++) {
  wg.add(1)
  go(async () => {
    await worker(i, jobs, results)
    wg.done()
  })
}

// Close results when all workers are done
go(async () => {
  await wg.wait()
  results.close()
})

// Send jobs
for (let j = 0; j < 10; j++) {
  await jobs.send(j)
}
jobs.close()

// Collect results (fan-in)
for await (const result of results) {
  console.log(result)
}

console.log('all done')
