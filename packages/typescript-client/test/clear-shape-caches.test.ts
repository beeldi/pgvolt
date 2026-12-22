import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { ShapeStream, clearShapeCaches } from '../src'
import { expiredShapesCache } from '../src/expired-shapes-cache'
import { upToDateTracker } from '../src/up-to-date-tracker'

describe(`clearShapeCaches`, () => {
  const shapeUrl = `https://example.com/v1/shape?table=foo`
  const storedKeys = () =>
    Object.values({ ...localStorage }).flatMap((entries) =>
      Object.keys(JSON.parse(entries as string))
    )

  beforeEach(() => {
    vi.useFakeTimers()
    clearShapeCaches()
    localStorage.clear()
  })

  afterEach(() => {
    vi.useRealTimers()
    clearShapeCaches()
  })

  it(`forgets every shape, and a save still pending does not bring one back`, async () => {
    expiredShapesCache.markExpired(shapeUrl, `handle-1`)
    upToDateTracker.recordUpToDate(shapeUrl, `cursor-1`)
    // Within the throttle window of the first, so its save waits on a timer.
    upToDateTracker.recordUpToDate(`${shapeUrl}&where=a`, `cursor-1`)

    clearShapeCaches()

    expect(expiredShapesCache.getExpiredHandle(shapeUrl)).toBeNull()
    expect(upToDateTracker.shouldEnterReplayMode(shapeUrl)).toBeNull()
    expect(storedKeys()).toEqual([])

    await vi.advanceTimersByTimeAsync(120_000)
    expect(storedKeys()).toEqual([])
  })

  it(`a response being parsed when its stream is aborted records nothing`, async () => {
    const aborter = new AbortController()
    const recordUpToDate = vi.spyOn(upToDateTracker, `recordUpToDate`)
    const stream = new ShapeStream({
      url: `https://example.com/v1/shape`,
      params: { table: `foo` },
      signal: aborter.signal,
      parser: {
        int4: (value: string) => {
          aborter.abort()
          return Number(value)
        },
      },
      fetchClient: async () =>
        new Response(
          JSON.stringify([
            {
              key: `foo/1`,
              value: { id: `1` },
              headers: { operation: `insert` },
            },
            { headers: { control: `up-to-date` } },
          ]),
          {
            status: 200,
            headers: {
              'electric-handle': `handle-1`,
              'electric-offset': `0_0`,
              'electric-schema': `{"id":{"type":"int4"}}`,
              'electric-up-to-date': ``,
            },
          }
        ),
    })
    stream.subscribe(() => {})

    await vi.waitFor(() => expect(aborter.signal.aborted).toBe(true))
    await vi.advanceTimersByTimeAsync(0)

    expect(recordUpToDate).not.toHaveBeenCalled()
    expect(storedKeys()).toEqual([])
    recordUpToDate.mockRestore()
  })
})
