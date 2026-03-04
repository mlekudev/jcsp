// Pipeline pattern: chain processing stages connected by channels.
// Each stage is a goroutine. Data flows left to right.
// This is the CSP way to build data processing pipelines.

import { chan, go, CLOSED } from '../chan.js'

// Generate integers
function generate(nums) {
  const out = chan()
  go(async () => {
    for (const n of nums) {
      await out.send(n)
    }
    out.close()
  })
  return out
}

// Square each number
function square(input) {
  const out = chan()
  go(async () => {
    for await (const n of input) {
      await out.send(n * n)
    }
    out.close()
  })
  return out
}

// Filter: only pass values matching predicate
function filter(input, pred) {
  const out = chan()
  go(async () => {
    for await (const n of input) {
      if (pred(n)) {
        await out.send(n)
      }
    }
    out.close()
  })
  return out
}

// Print each value
async function printer(input) {
  for await (const n of input) {
    console.log(n)
  }
}

// Pipeline: generate -> square -> filter (even only) -> print
const numbers = generate([1, 2, 3, 4, 5, 6, 7, 8, 9, 10])
const squared = square(numbers)
const evens = filter(squared, n => n % 2 === 0)

console.log('even squares of 1..10:')
await printer(evens)
