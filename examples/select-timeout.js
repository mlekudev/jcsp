// Select with timeout: receive from a channel or time out.
// Shows how select + after() gives you Go's select with time.After.

import { chan, go, select, recv, otherwise, after } from '../chan.js'

const ch = chan()

// Slow producer - takes 200ms per value
go(async () => {
  for (let i = 0; i < 5; i++) {
    await new Promise(r => setTimeout(r, 200))
    await ch.send(i)
  }
  ch.close()
})

// Consumer with timeout
for (let i = 0; i < 8; i++) {
  const timeout = after(150)
  const result = await select(
    recv(ch, val => ({ type: 'value', val })),
    recv(timeout, () => ({ type: 'timeout' })),
  )

  if (result.type === 'timeout') {
    console.log(`attempt ${i}: timed out`)
  } else {
    console.log(`attempt ${i}: got ${result.val}`)
  }
}
