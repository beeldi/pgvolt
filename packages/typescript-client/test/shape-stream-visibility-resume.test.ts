import { afterEach, describe, expect, it, vi } from 'vitest'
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
})
