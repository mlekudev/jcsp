// jcsp - CSP channels and coroutines for JavaScript
// No dependencies. No TypeScript. No framework. Just CSP.
//
// Based on Hoare's Communicating Sequential Processes (1978)
// and the Go channel semantics that Rob Pike got right.

// ── Channel ──────────────────────────────────────────────────────────────────

const CLOSED = Symbol('CLOSED')

class Channel {
  constructor(capacity = 0) {
    this._capacity = capacity
    this._buffer = []
    this._sendQ = []  // waiting senders: { value, resolve }
    this._recvQ = []  // waiting receivers: { resolve }
    this._closed = false
  }

  // Send a value into the channel. Returns a promise that resolves
  // when the value has been received (unbuffered) or buffered.
  // Panics if channel is closed, just like Go.
  send(value) {
    if (this._closed) {
      throw new Error('send on closed channel')
    }

    // If a receiver is already waiting, hand off directly (rendezvous)
    if (this._recvQ.length > 0) {
      const receiver = this._recvQ.shift()
      receiver.resolve(value)
      return Promise.resolve()
    }

    // If there's buffer space, buffer it
    if (this._buffer.length < this._capacity) {
      this._buffer.push(value)
      return Promise.resolve()
    }

    // Otherwise block the sender until a receiver arrives
    return new Promise(resolve => {
      this._sendQ.push({ value, resolve })
    })
  }

  // Receive a value from the channel. Returns a promise that resolves
  // with the value, or CLOSED if the channel is closed and drained.
  recv() {
    // Drain buffer first
    if (this._buffer.length > 0) {
      const value = this._buffer.shift()
      // If senders are waiting and we just freed buffer space, let one in
      if (this._sendQ.length > 0) {
        const sender = this._sendQ.shift()
        this._buffer.push(sender.value)
        sender.resolve()
      }
      return Promise.resolve(value)
    }

    // If a sender is waiting, take directly (rendezvous)
    if (this._sendQ.length > 0) {
      const sender = this._sendQ.shift()
      sender.resolve()
      return Promise.resolve(sender.value)
    }

    // If closed and nothing buffered/waiting, signal done
    if (this._closed) {
      return Promise.resolve(CLOSED)
    }

    // Block the receiver until a sender arrives or channel closes
    return new Promise(resolve => {
      this._recvQ.push({ resolve })
    })
  }

  // Close the channel. Pending receivers get CLOSED.
  // Pending senders panic (like Go).
  close() {
    if (this._closed) {
      throw new Error('close of closed channel')
    }
    this._closed = true

    // Wake all waiting receivers with CLOSED
    while (this._recvQ.length > 0) {
      const receiver = this._recvQ.shift()
      receiver.resolve(CLOSED)
    }

    // Panic on waiting senders (Go behavior)
    if (this._sendQ.length > 0) {
      this._sendQ.length = 0
      throw new Error('close of channel with pending senders')
    }
  }

  get closed() {
    return this._closed
  }

  get length() {
    return this._buffer.length
  }

  // Async iterator: for await (const val of ch) { ... }
  // Iterates until channel is closed and drained.
  [Symbol.asyncIterator]() {
    const ch = this
    return {
      async next() {
        const value = await ch.recv()
        if (value === CLOSED) {
          return { done: true, value: undefined }
        }
        return { done: false, value }
      }
    }
  }
}

// ── Channel factories ────────────────────────────────────────────────────────

// chan() - unbuffered channel (rendezvous)
// chan(n) - buffered channel with capacity n
function chan(capacity = 0) {
  return new Channel(capacity)
}

// ── go() - launch a "goroutine" ──────────────────────────────────────────────
// Just kicks off an async function. The name is the point.
// Returns the promise so you can await it if you want (but you usually don't).

function go(fn) {
  const p = fn()
  // Swallow unhandled rejections from fire-and-forget goroutines
  // (just like Go silently panics goroutines unless you recover).
  // But in debug mode you probably want to see them.
  p.catch(err => {
    console.error('goroutine panic:', err)
  })
  return p
}

// ── select() ─────────────────────────────────────────────────────────────────
// Multiplexes over multiple channel operations.
//
// Usage:
//   const result = await select(
//     recv(ch1, val => ({ from: 'ch1', val })),
//     recv(ch2, val => ({ from: 'ch2', val })),
//     send(ch3, 42, () => ({ sent: true })),
//     otherwise(() => ({ default: true })),
//   )
//
// If multiple cases are ready, one is chosen at random (like Go).
// If none are ready and no default, blocks until one is.

// Case constructors
function recv(ch, fn) {
  return { type: 'recv', ch, fn: fn || (v => v) }
}

function send(ch, value, fn) {
  return { type: 'send', ch, value, fn: fn || (() => undefined) }
}

function otherwise(fn) {
  return { type: 'default', fn: fn || (() => undefined) }
}

// Shuffle array in place (Fisher-Yates) for fair select
function shuffle(arr) {
  for (let i = arr.length - 1; i > 0; i--) {
    const j = Math.floor(Math.random() * (i + 1))
    ;[arr[i], arr[j]] = [arr[j], arr[i]]
  }
  return arr
}

async function select(...cases) {
  let defaultCase = null
  const ops = []

  for (const c of cases) {
    if (c.type === 'default') {
      defaultCase = c
    } else {
      ops.push(c)
    }
  }

  // Shuffle for fairness
  shuffle(ops)

  // First pass: check if any operation can complete immediately
  for (const op of ops) {
    if (op.type === 'recv') {
      const ch = op.ch
      // Can receive immediately if: buffer has data, sender waiting, or closed
      if (ch._buffer.length > 0 || ch._sendQ.length > 0 || ch._closed) {
        const val = await ch.recv()
        return op.fn(val)
      }
    } else if (op.type === 'send') {
      const ch = op.ch
      if (ch._closed) {
        throw new Error('send on closed channel')
      }
      // Can send immediately if: receiver waiting, or buffer has space
      if (ch._recvQ.length > 0 || ch._buffer.length < ch._capacity) {
        await ch.send(op.value)
        return op.fn()
      }
    }
  }

  // Nothing ready immediately
  if (defaultCase) {
    return defaultCase.fn()
  }

  // Second pass: block until one completes.
  // Register on all channels, first one to fire wins, cancel the rest.
  return new Promise((resolve, reject) => {
    let done = false
    const cleanups = []

    for (const op of ops) {
      if (op.type === 'recv') {
        const entry = {
          resolve: (val) => {
            if (done) {
              // Already resolved by another case. We've received a value
              // that we can't put back. This is the "lost wakeup" problem.
              // We push it back into the channel's buffer as best-effort.
              if (!op.ch._closed) {
                op.ch._buffer.unshift(val)
                // Wake another receiver if one exists
                if (op.ch._recvQ.length > 0) {
                  const next = op.ch._recvQ.shift()
                  next.resolve(op.ch._buffer.shift())
                }
              }
              return
            }
            done = true
            cleanup()
            resolve(op.fn(val))
          }
        }
        op.ch._recvQ.push(entry)
        cleanups.push(() => {
          const idx = op.ch._recvQ.indexOf(entry)
          if (idx !== -1) op.ch._recvQ.splice(idx, 1)
        })
      } else if (op.type === 'send') {
        if (op.ch._closed) {
          reject(new Error('send on closed channel'))
          return
        }
        const entry = {
          value: op.value,
          resolve: () => {
            if (done) return
            done = true
            cleanup()
            resolve(op.fn())
          }
        }
        op.ch._sendQ.push(entry)
        cleanups.push(() => {
          const idx = op.ch._sendQ.indexOf(entry)
          if (idx !== -1) op.ch._sendQ.splice(idx, 1)
        })
      }
    }

    function cleanup() {
      for (const fn of cleanups) fn()
    }
  })
}

// ── Utilities ────────────────────────────────────────────────────────────────

// Merge multiple channels into one. Output channel closes when all inputs close.
function merge(...channels) {
  const out = chan()
  let remaining = channels.length
  for (const ch of channels) {
    go(async () => {
      for await (const val of ch) {
        await out.send(val)
      }
      remaining--
      if (remaining === 0) {
        out.close()
      }
    })
  }
  return out
}

// Pipe values from one channel to another. Closes dst when src closes.
function pipe(src, dst) {
  go(async () => {
    for await (const val of src) {
      await dst.send(val)
    }
    dst.close()
  })
}

// Create a channel that closes after ms milliseconds (like Go's time.After)
function after(ms) {
  const ch = chan()
  setTimeout(() => ch.close(), ms)
  return ch
}

// Create a channel that sends a value every ms milliseconds (like Go's time.Tick)
function tick(ms) {
  const ch = chan()
  const id = setInterval(() => {
    // Non-blocking send: if nobody is receiving, skip the tick
    if (ch._recvQ.length > 0) {
      ch.send(Date.now())
    }
  }, ms)
  // Clean up on close - monkey-patch close to also clear interval
  const origClose = ch.close.bind(ch)
  ch.close = () => {
    clearInterval(id)
    origClose()
  }
  return ch
}

// WaitGroup - like sync.WaitGroup
class WaitGroup {
  constructor() {
    this._count = 0
    this._waiters = []
  }

  add(n = 1) {
    this._count += n
    if (this._count < 0) {
      throw new Error('negative WaitGroup counter')
    }
  }

  done() {
    this._count--
    if (this._count < 0) {
      throw new Error('negative WaitGroup counter')
    }
    if (this._count === 0) {
      for (const resolve of this._waiters) {
        resolve()
      }
      this._waiters.length = 0
    }
  }

  wait() {
    if (this._count === 0) {
      return Promise.resolve()
    }
    return new Promise(resolve => {
      this._waiters.push(resolve)
    })
  }
}

// ── Exports ──────────────────────────────────────────────────────────────────

export {
  CLOSED,
  Channel,
  chan,
  go,
  select,
  recv,
  send,
  otherwise,
  merge,
  pipe,
  after,
  tick,
  WaitGroup,
}
