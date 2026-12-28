import { afterEach, describe, expect, it, vi } from 'vitest'
import * as fc from 'fast-check'
import { ShapeStream } from '../src/client'
import type {
  RuntimeVisibilityAdapter,
  RuntimeVisibilityState,
} from '../src/client'
import {
  MockFetchHarness,
  upToDateResponse,
} from './support/mock-fetch-harness'

// A visibility adapter whose unsubscribe genuinely detaches the callback, so a
// resume delivered after teardown reaches nothing. The browser `document` mock
// cannot express this: its removeEventListener is a no-op, so a removed handler
// still fires and hides the regression.
function controllableVisibility() {
  let callback: ((state: RuntimeVisibilityState) => void) | undefined
  let state: RuntimeVisibilityState = `visible`

  const adapter: RuntimeVisibilityAdapter = {
    getCurrentState: () => state,
    subscribe: (cb) => {
      callback = cb
      return () => {
        callback = undefined
      }
    },
  }

  return {
    adapter,
    setState(next: RuntimeVisibilityState) {
      state = next
      callback?.(next)
    },
    get subscribed() {
      return callback !== undefined
    },
  }
}

type Interruption = () => Promise<void>

// A shape of one row, then what `addRow` adds. A long poll is held until a row is added or it is
// aborted. `answers` stand in for the server's answer to the first requests, in order.
function shapeServer(answers: Array<() => Response>) {
  const requests: URL[] = []
  const openLongPolls = new Set<() => void>()
  let lastRow = 1
  let handle = `handle`

  const rowsAfter = (offset: number): Response => {
    const rows = Array.from({ length: lastRow }, (_, i) => i + 1).filter(
      (id) => id > offset
    )
    return new Response(
      JSON.stringify([
        ...rows.map((id) => ({
          key: `row-${id}`,
          value: { id: `${id}` },
          headers: { operation: `insert` },
        })),
        { headers: { control: `up-to-date` } },
      ]),
      {
        status: 200,
        headers: {
          'electric-handle': handle,
          'electric-offset': `${lastRow}_0`,
          'electric-schema': `{}`,
          'electric-cursor': `${lastRow}`,
        },
      }
    )
  }

  const fetchClient: typeof fetch = async (input, init) => {
    const url = new URL(input.toString())
    requests.push(url)
    const answer = answers.shift()
    if (answer) return answer()

    const offset = parseInt(url.searchParams.get(`offset`)!)
    if (!url.searchParams.has(`live`) || offset < lastRow) {
      return rowsAfter(offset)
    }
    return new Promise((resolve, reject) => {
      const respond = () => {
        openLongPolls.delete(respond)
        resolve(rowsAfter(offset))
      }
      openLongPolls.add(respond)
      init!.signal!.addEventListener(`abort`, () => {
        openLongPolls.delete(respond)
        reject(new DOMException(`Aborted`, `AbortError`))
      })
    })
  }

  return {
    fetchClient,
    requests,
    openLongPolls,
    rotate() {
      handle = `next-handle`
      return conflict(handle)
    },
    addRow() {
      lastRow++
      for (const respond of [...openLongPolls]) respond()
    },
  }
}

const conflict = (handle = `handle`) =>
  new Response(`[]`, { status: 409, headers: { 'electric-handle': handle } })

const sameOffset = () =>
  new Response(`[]`, {
    status: 200,
    headers: {
      'electric-handle': `handle`,
      'electric-offset': `0_5`,
      'electric-schema': `{}`,
      'electric-cursor': `1`,
    },
  })

const badRequest = () => new Response(`{}`, { status: 400 })

describe(`ShapeStream visibility pause/resume`, () => {
  let cleanup: () => void = () => {}
  afterEach(() => cleanup())

  // A visibility pause runs #teardown (via #start's per-request-return teardown), which used to
  // drop the visibility listener. That listener is registered once in the constructor, not per
  // #start, so dropping it left nothing to observe the tab becoming visible again and the stream
  // never resumed. Teardown must keep the listener; only the terminal #stop path drops it.
  it(`resumes long-polling after a hidden -> visible cycle`, async () => {
    const harness = new MockFetchHarness()
    harness.onFallback(() => upToDateResponse())
    const aborter = new AbortController()
    const visibility = controllableVisibility()

    const stream = new ShapeStream({
      url: `http://localhost:3000/v1/shape`,
      params: { table: `test_table` },
      fetchClient: harness.fetchClient,
      signal: aborter.signal,
      runtimeVisibility: visibility.adapter,
    })
    cleanup = () => aborter.abort()

    stream.subscribe(() => {})

    await vi.waitFor(() => expect(stream.isUpToDate).toBe(true))
    await vi.waitFor(() =>
      expect(harness.consumedCount).toBeGreaterThanOrEqual(3)
    )

    visibility.setState(`hidden`)
    await vi.waitFor(() => expect(stream.isPaused()).toBe(true))
    const countWhilePaused = harness.consumedCount
    await new Promise((resolve) => setTimeout(resolve, 50))

    expect(harness.consumedCount).toBe(countWhilePaused)
    expect(visibility.subscribed).toBe(true)

    visibility.setState(`visible`)

    await vi.waitFor(() =>
      expect(harness.consumedCount).toBeGreaterThan(countWhilePaused)
    )
  })

  // The pause aborts a held long poll, and the resume starts the next request loop while the first
  // is still unwinding. What wraps `fetch` decides how many promise jobs the abort takes, so sweep
  // it to land the end of the first loop at every point of the second. Without the watchdog, which
  // settles a request on its abort, the first loop itself ends that late.
  it.each([45_000, false] as const)(
    `keeps going after a hidden -> visible cycle in one task (liveRequestTimeoutMs: %s)`,
    async (liveRequestTimeoutMs) => {
      const resumeWith = async (abortJobs: number) => {
        const aborter = new AbortController()
        const visibility = controllableVisibility()
        const errors: string[] = []
        let longPolls = 0

        const stream = new ShapeStream({
          url: `http://localhost:3000/v1/shape`,
          params: { table: `test_table` },
          headers: { Authorization: async () => `Bearer token` },
          signal: aborter.signal,
          runtimeVisibility: visibility.adapter,
          liveRequestTimeoutMs,
          onError: (error) => {
            errors.push(error.message)
          },
          fetchClient: async (input, init) => {
            if (!new URL(input.toString()).searchParams.has(`live`)) {
              return upToDateResponse()
            }
            longPolls++
            return new Promise((_resolve, reject) => {
              init!.signal!.addEventListener(`abort`, async () => {
                for (let job = 0; job < abortJobs; job++) await null
                reject(new DOMException(`Aborted`, `AbortError`))
              })
            })
          },
        })
        stream.subscribe(() => {})
        const requested = (count: number) =>
          vi.waitFor(() => expect(longPolls).toBe(count), { interval: 1 })
        await requested(1)

        visibility.setState(`hidden`)
        visibility.setState(`visible`)
        await requested(2)
        // Every promise job of the abort is done by the next task.
        await new Promise((resolve) => setTimeout(resolve, 0))

        const isConnected = stream.isConnected()
        aborter.abort()
        return { abortJobs, errors, isConnected }
      }

      const sweep = Array.from({ length: 100 }, (_, jobs) => jobs)
      for (const abortJobs of sweep) {
        expect(await resumeWith(abortJobs)).toEqual({
          abortJobs,
          errors: [],
          isConnected: true,
        })
      }
    }
  )

  // Each of these holds the request loop with no request of its own to abort, so a pause that is
  // over before the wait ends leaves it unaware that the resume started another loop.
  it.each([
    { wait: `the headers`, answers: [] },
    { wait: `a subscriber handling rows`, answers: [] },
    {
      wait: `a subscriber told to start over by a 409`,
      answers: [() => conflict()],
    },
    {
      wait: `a subscriber told to start over by the fast-loop guard`,
      answers: Array(6).fill(sameOffset),
    },
    { wait: `the fast-loop backoff`, answers: Array(12).fill(sameOffset) },
    { wait: `the wait before an error retry`, answers: [badRequest] },
  ])(
    `keeps one request loop through a hidden -> visible cycle during $wait`,
    async ({ wait, answers }) => {
      vi.spyOn(console, `warn`).mockImplementation(() => {})
      vi.spyOn(Math, `random`).mockReturnValue(0.3)
      const server = shapeServer([...answers])
      const aborter = new AbortController()
      const visibility = controllableVisibility()
      const delivered: string[] = []
      let interrupted = false
      const interrupt: Interruption = async () => {
        if (interrupted) return
        interrupted = true
        visibility.setState(`hidden`)
        await new Promise((resolve) => setTimeout(resolve, 0))
        visibility.setState(`visible`)
        await new Promise((resolve) => setTimeout(resolve, 20))
      }
      const interruptAt = (point: string) =>
        point === wait ? interrupt() : undefined

      const stream = new ShapeStream({
        url: `http://localhost:3000/v1/shape`,
        params: { table: `test_table` },
        headers: {
          Authorization: async () => {
            await interruptAt(`the headers`)
            return `Bearer token`
          },
        },
        signal: aborter.signal,
        runtimeVisibility: visibility.adapter,
        fetchClient: server.fetchClient,
        onError: async () => {
          setTimeout(interrupt, 5)
          return {}
        },
      })
      cleanup = () => {
        aborter.abort()
        vi.restoreAllMocks()
      }

      stream.subscribe(async (messages) => {
        for (const message of messages) {
          if (`key` in message) {
            delivered.push(message.key)
            await interruptAt(`a subscriber handling rows`)
          } else if (message.headers.control === `must-refetch`) {
            delivered.length = 0
            await interruptAt(`a subscriber told to start over by a 409`)
            await interruptAt(
              `a subscriber told to start over by the fast-loop guard`
            )
            if (wait === `the fast-loop backoff`) setTimeout(interrupt, 30)
          }
        }
      })

      await vi.waitFor(
        () => {
          expect(interrupted).toBe(true)
          expect(server.openLongPolls.size).toBeGreaterThan(0)
        },
        { timeout: 5_000 }
      )
      // Longer than any wait above, so that a second loop has had time to send its request.
      await new Promise((resolve) => setTimeout(resolve, 200))
      expect(server.openLongPolls.size).toBe(1)

      server.addRow()
      await vi.waitFor(() => expect(server.openLongPolls.size).toBe(1))
      expect(delivered).toEqual([`row-1`, `row-2`])
    }
  )

  it.each([
    { moment: `while a subscriber starts over`, isRequestHeld: false },
    { moment: `while the next request is open`, isRequestHeld: true },
  ])(
    `keeps the cache buster of a 409 through a hidden -> visible cycle $moment`,
    async ({ isRequestHeld }) => {
      const aborter = new AbortController()
      const visibility = controllableVisibility()
      const requests: URL[] = []
      const hideAndShow = () => {
        visibility.setState(`hidden`)
        visibility.setState(`visible`)
      }

      const stream = new ShapeStream({
        url: `http://localhost:3000/v1/shape`,
        params: { table: `test_table` },
        signal: aborter.signal,
        runtimeVisibility: visibility.adapter,
        fetchClient: async (input, init) => {
          requests.push(new URL(input.toString()))
          if (requests.length === 1) return conflict()
          return new Promise((_resolve, reject) => {
            init!.signal!.addEventListener(`abort`, () =>
              reject(new DOMException(`Aborted`, `AbortError`))
            )
            if (isRequestHeld && requests.length === 2) {
              setTimeout(hideAndShow, 0)
            }
          })
        },
      })
      cleanup = () => aborter.abort()

      stream.subscribe(async () => {
        if (!isRequestHeld) {
          hideAndShow()
          await new Promise((resolve) => setTimeout(resolve, 20))
        }
      })

      const expected = isRequestHeld ? 3 : 2
      await vi.waitFor(() =>
        expect(requests.length).toBeGreaterThanOrEqual(expected)
      )
      await new Promise((resolve) => setTimeout(resolve, 50))

      expect(
        requests.map((url) => url.searchParams.has(`cache-buster`))
      ).toEqual([false, ...Array(expected - 1).fill(true)])
    }
  )

  it(`keeps the cache buster of a 409 of the resumed loop when the one before it comes back`, async () => {
    const server = shapeServer([])
    const aborter = new AbortController()
    const visibility = controllableVisibility()
    const afterConflict: URL[] = []
    let isResumed = false
    let isRotated = false

    const stream = new ShapeStream({
      url: `http://localhost:3000/v1/shape`,
      params: { table: `test_table` },
      signal: aborter.signal,
      runtimeVisibility: visibility.adapter,
      fetchClient: async (input, init) => {
        if (isResumed && !isRotated) {
          isRotated = true
          return server.rotate()
        }
        if (isRotated) afterConflict.push(new URL(input.toString()))
        return server.fetchClient(input, init)
      },
    })
    cleanup = () => aborter.abort()

    stream.subscribe(async () => {
      if (isResumed) return
      visibility.setState(`hidden`)
      visibility.setState(`visible`)
      isResumed = true
      await new Promise((resolve) => setTimeout(resolve, 20))
    })

    await vi.waitFor(() => expect(server.openLongPolls.size).toBe(1))
    expect(afterConflict[0].searchParams.has(`cache-buster`)).toBe(true)
  })

  it(`leaves an error of the resumed loop to that loop when the one before it comes back`, async () => {
    const server = shapeServer([])
    const aborter = new AbortController()
    const visibility = controllableVisibility()
    let errors = 0
    let isResumed = false

    const stream = new ShapeStream({
      url: `http://localhost:3000/v1/shape`,
      params: { table: `test_table` },
      signal: aborter.signal,
      runtimeVisibility: visibility.adapter,
      backoffOptions: { initialDelay: 4, maxDelay: 4, multiplier: 1 },
      fetchClient: async (input, init) =>
        isResumed && errors === 0
          ? badRequest()
          : server.fetchClient(input, init),
      onError: async () => {
        errors++
        await new Promise((resolve) => setTimeout(resolve, 60))
        return {}
      },
    })
    cleanup = () => aborter.abort()

    stream.subscribe(async () => {
      if (isResumed) return
      visibility.setState(`hidden`)
      visibility.setState(`visible`)
      isResumed = true
      await new Promise((resolve) => setTimeout(resolve, 20))
    })

    await vi.waitFor(() => expect(server.openLongPolls.size).toBe(1))
    expect(errors).toBe(1)
  })

  // Every wait of the loop takes a few milliseconds, so a cycle of the page can start and end inside
  // any of them. Seeded, so that a failure repeats.
  it(`delivers every row once with one open request, whenever the page hides and shows`, async () => {
    const milliseconds = fc.integer({ min: 0, max: 4 })
    const event = fc.record({
      after: milliseconds,
      kind: fc.constantFrom(
        ...Array<`toggle`>(4).fill(`toggle`),
        `append`,
        `rotate`,
        `fail`
      ),
    })
    vi.useFakeTimers()
    vi.spyOn(Math, `random`).mockReturnValue(0.5)
    cleanup = () => {
      vi.useRealTimers()
      vi.restoreAllMocks()
    }
    const wait = (ms: number) =>
      ms === 0
        ? Promise.resolve()
        : new Promise<void>((resolve) => setTimeout(resolve, ms))

    await fc.assert(
      fc.asyncProperty(
        fc.array(event, { minLength: 2, maxLength: 14 }),
        fc.array(milliseconds, { minLength: 3, maxLength: 9 }),
        async (events, latencies) => {
          const visibility = controllableVisibility()
          const aborter = new AbortController()
          const rows = new Set<string>()
          const problems: string[] = []
          let step = 0
          const latency = () => wait(latencies[step++ % latencies.length])
          let lastRow = 1
          let generation = 1
          let failuresDue = 0
          let failures = 0
          let handledFailures = 0
          let isStartingOver = false
          const openRequests = new Set<AbortSignal>()
          let changed: Array<() => void> = []
          const change = () => {
            for (const wake of changed.splice(0)) wake()
          }

          const respond = (offset: number, handle: string | null) => {
            const current = `handle-${generation}`
            const headers = {
              'electric-handle': current,
              'electric-offset': `${lastRow}_0`,
              'electric-schema': `{}`,
              'electric-cursor': `${lastRow}`,
            }
            if (handle && handle !== current) {
              return new Response(`[]`, { status: 409, headers })
            }
            const ids = Array.from({ length: lastRow }, (_, i) => i + 1)
            return new Response(
              JSON.stringify([
                ...ids
                  .filter((id) => id > offset)
                  .map((id) => ({
                    key: `row-${id}`,
                    value: { id: `${id}` },
                    headers: { operation: `insert` },
                  })),
                { headers: { control: `up-to-date` } },
              ]),
              { status: 200, headers }
            )
          }

          const stream = new ShapeStream({
            url: `http://localhost:3000/v1/shape`,
            params: { table: `test_table` },
            headers: {
              Authorization: async () => {
                await latency()
                return `Bearer token`
              },
            },
            signal: aborter.signal,
            runtimeVisibility: visibility.adapter,
            liveRequestTimeoutMs: false,
            backoffOptions: { initialDelay: 4, maxDelay: 4, multiplier: 1 },
            onError: async () => {
              handledFailures++
              if (handledFailures > failures) problems.push(`a failure twice`)
              await latency()
              return {}
            },
            fetchClient: async (input, init) => {
              const { searchParams } = new URL(input.toString())
              const offset = parseInt(searchParams.get(`offset`)!)
              const handle = searchParams.get(`handle`)
              const signal = init!.signal!
              if (!signal.aborted) openRequests.add(signal)
              if (openRequests.size > 1) problems.push(`two open requests`)
              if (isStartingOver && !searchParams.has(`cache-buster`)) {
                problems.push(`no cache buster after a 409`)
              }
              const aborted = new Promise<never>((_resolve, reject) => {
                const abort = () => {
                  openRequests.delete(signal)
                  reject(new DOMException(`Aborted`, `AbortError`))
                }
                if (signal.aborted) abort()
                signal.addEventListener(`abort`, abort)
              })
              const answer = async () => {
                await latency()
                while (
                  searchParams.has(`live`) &&
                  offset === lastRow &&
                  handle === `handle-${generation}` &&
                  failuresDue === 0
                ) {
                  await new Promise<void>((resolve) => changed.push(resolve))
                }
                if (failuresDue > 0 && !signal.aborted) {
                  failuresDue--
                  failures++
                  return badRequest()
                }
                return respond(offset, handle)
              }
              try {
                const response = await Promise.race([answer(), aborted])
                isStartingOver = false
                return response
              } finally {
                openRequests.delete(signal)
              }
            },
          })
          stream.subscribe(async (messages) => {
            for (const message of messages) {
              if (`key` in message) {
                if (rows.has(message.key)) problems.push(`${message.key} twice`)
                rows.add(message.key)
              } else if (message.headers.control === `must-refetch`) {
                rows.clear()
                isStartingOver = true
              }
            }
            await latency()
          })

          let isVisible = true
          for (const { after, kind } of events) {
            await vi.advanceTimersByTimeAsync(after)
            if (kind === `toggle`) {
              isVisible = !isVisible
              visibility.setState(isVisible ? `visible` : `hidden`)
            } else {
              if (kind === `append`) lastRow++
              else if (kind === `rotate`) generation++
              else failuresDue++
              change()
            }
          }
          visibility.setState(`visible`)
          await vi.advanceTimersByTimeAsync(200)
          lastRow++
          change()
          await vi.advanceTimersByTimeAsync(200)
          aborter.abort()
          await vi.advanceTimersByTimeAsync(10)

          expect({ problems, rows: rows.size }).toEqual({
            problems: [],
            rows: lastRow,
          })
        }
      ),
      { numRuns: 500, seed: 1 }
    )
  })
})
