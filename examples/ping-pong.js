// Classic CSP ping-pong: two goroutines passing a ball back and forth.
// Equivalent Go: https://go.dev/play/p/9S0AKBqhPVH

import { chan, go, CLOSED } from '../chan.js'

const ball = chan()

async function player(name, table) {
  for await (const hit of table) {
    console.log(`${name}: hit ${hit}`)
    await new Promise(r => setTimeout(r, 50))
    await table.send(hit + 1)
  }
  console.log(`${name}: table closed`)
}

// Two players, one ball
go(() => player('ping', ball))
go(() => player('pong', ball))

// Serve
await ball.send(0)

// Let them play for a bit, then close
setTimeout(() => ball.close(), 500)
