import { describe, it } from 'node:test'
import assert from 'node:assert/strict'
import { chan, go, select, recv, send, otherwise, CLOSED, merge, pipe, after, tick, WaitGroup } from './chan.js'

describe('Channel', () => {
  it('unbuffered send/recv rendezvous', async () => {
    const ch = chan()
    let received
    go(async () => { received = await ch.recv() })
    await ch.send(42)
    // Yield to let the recv goroutine run
    await new Promise(r => setTimeout(r, 0))
    assert.equal(received, 42)
  })

  it('buffered channel does not block under capacity', async () => {
    const ch = chan(2)
    await ch.send(1)
    await ch.send(2)
    assert.equal(ch.length, 2)
    assert.equal(await ch.recv(), 1)
    assert.equal(await ch.recv(), 2)
  })

  it('send on closed channel throws', async () => {
    const ch = chan()
    ch.close()
    assert.throws(() => ch.send(1), /send on closed channel/)
  })

  it('close of closed channel throws', () => {
    const ch = chan()
    ch.close()
    assert.throws(() => ch.close(), /close of closed channel/)
  })

  it('recv on closed empty channel returns CLOSED', async () => {
    const ch = chan()
    ch.close()
    assert.equal(await ch.recv(), CLOSED)
  })

  it('recv drains buffer before returning CLOSED', async () => {
    const ch = chan(3)
    await ch.send(1)
    await ch.send(2)
    await ch.send(3)
    ch.close()
    assert.equal(await ch.recv(), 1)
    assert.equal(await ch.recv(), 2)
    assert.equal(await ch.recv(), 3)
    assert.equal(await ch.recv(), CLOSED)
  })

  it('async iterator reads until close', async () => {
    const ch = chan(3)
    await ch.send('a')
    await ch.send('b')
    await ch.send('c')
    ch.close()

    const values = []
    for await (const v of ch) {
      values.push(v)
    }
    assert.deepEqual(values, ['a', 'b', 'c'])
  })

  it('multiple goroutines sending and receiving', async () => {
    const ch = chan()
    const values = []
    const n = 10

    for (let i = 0; i < n; i++) {
      go(async () => { await ch.send(i) })
    }

    for (let i = 0; i < n; i++) {
      values.push(await ch.recv())
    }

    assert.equal(values.length, n)
    // All values should be present (order may vary)
    assert.deepEqual(values.sort((a, b) => a - b), [0,1,2,3,4,5,6,7,8,9])
  })
})

describe('select', () => {
  it('receives from ready channel', async () => {
    const ch1 = chan(1)
    const ch2 = chan(1)
    await ch2.send('hello')

    const result = await select(
      recv(ch1, v => ({ from: 1, v })),
      recv(ch2, v => ({ from: 2, v })),
    )
    assert.equal(result.from, 2)
    assert.equal(result.v, 'hello')
  })

  it('uses default when nothing ready', async () => {
    const ch = chan()
    const result = await select(
      recv(ch, v => ({ got: v })),
      otherwise(() => 'default'),
    )
    assert.equal(result, 'default')
  })

  it('send case works', async () => {
    const ch = chan()
    let received

    // Start a receiver
    go(async () => { received = await ch.recv() })
    await new Promise(r => setTimeout(r, 10))

    const result = await select(
      send(ch, 99, () => 'sent'),
    )
    assert.equal(result, 'sent')
    await new Promise(r => setTimeout(r, 0))
    assert.equal(received, 99)
  })
})

describe('WaitGroup', () => {
  it('waits for all goroutines', async () => {
    const wg = new WaitGroup()
    const results = []

    for (let i = 0; i < 5; i++) {
      wg.add(1)
      go(async () => {
        await new Promise(r => setTimeout(r, Math.random() * 50))
        results.push(i)
        wg.done()
      })
    }

    await wg.wait()
    assert.equal(results.length, 5)
  })

  it('wait resolves immediately when count is 0', async () => {
    const wg = new WaitGroup()
    await wg.wait() // should not hang
  })
})

describe('merge', () => {
  it('merges multiple channels', async () => {
    const a = chan(2)
    const b = chan(2)
    await a.send(1)
    await a.send(2)
    a.close()
    await b.send(3)
    await b.send(4)
    b.close()

    const out = merge(a, b)
    const values = []
    for await (const v of out) {
      values.push(v)
    }
    assert.deepEqual(values.sort((a, b) => a - b), [1, 2, 3, 4])
  })
})

describe('pipe', () => {
  it('pipes values from src to dst', async () => {
    const src = chan(3)
    const dst = chan(3)
    await src.send(10)
    await src.send(20)
    await src.send(30)
    src.close()

    pipe(src, dst)

    const values = []
    for await (const v of dst) {
      values.push(v)
    }
    assert.deepEqual(values, [10, 20, 30])
  })
})

describe('after', () => {
  it('closes after timeout', async () => {
    const ch = after(50)
    const val = await ch.recv()
    assert.equal(val, CLOSED)
  })
})
