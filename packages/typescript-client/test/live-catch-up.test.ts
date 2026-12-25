import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { Shape, ShapeStream, isChangeMessage, isControlMessage } from '../src'
import type { ShapeStreamOptions } from '../src'
import { expiredShapesCache } from '../src/expired-shapes-cache'
import { upToDateTracker } from '../src/up-to-date-tracker'

// How a stream that is already live asks for the rows it is missing.
describe(`live stream catch-up`, () => {
  const shapeUrl = `https://example.com/v1/shape`
  const backoffOptions = { initialDelay: 1, maxDelay: 1, multiplier: 1 }
  let aborter: AbortController

  beforeEach(() => {
    localStorage.clear()
    expiredShapesCache.clear()
    upToDateTracker.clear()
    aborter = new AbortController()
  })

  afterEach(() => aborter.abort())

  // The chunk that ends at `offset`, with one row, or none at the log's tip.
  function chunk(
    offset: number,
    opts: { upToDate: boolean; row?: boolean; handle?: number }
  ) {
    const messages: unknown[] = []
    if (opts.row) {
      messages.push({
        key: `foo/${offset}`,
        value: { id: offset },
        headers: { operation: `insert` },
      })
    }
    if (opts.upToDate) messages.push({ headers: { control: `up-to-date` } })
    return new Response(JSON.stringify(messages), {
      status: 200,
      headers: {
        'electric-handle': `handle-${opts.handle ?? 1}`,
        'electric-offset': `${offset}_0`,
        'electric-schema': `{"id":"int4"}`,
        'electric-cursor': `cursor-1`,
        ...(opts.upToDate ? { 'electric-up-to-date': `` } : {}),
      },
    })
  }

  const hangUntilAborted = (init?: RequestInit) =>
    new Promise<Response>((_resolve, reject) => {
      init?.signal?.addEventListener(
        `abort`,
        () => reject(new Error(`AbortError`)),
        { once: true }
      )
    })

  function startStream(
    respond: (
      url: URL,
      count: number,
      init?: RequestInit
    ) => Promise<Response> | Response,
    {
      onRow,
      ...options
    }: Partial<
      Pick<
        ShapeStreamOptions,
        | `url`
        | `log`
        | `onError`
        | `backoffOptions`
        | `liveRequestTimeoutMs`
        | `retryWithLongPoll`
      >
    > & {
      onRow?: (id: unknown) => void | Promise<void>
    } = {}
  ) {
    const urls: URL[] = []
    const ids: unknown[] = []
    let upToDateCount = 0
    const stream = new ShapeStream({
      url: shapeUrl,
      params: { table: `foo` },
      signal: aborter.signal,
      backoffOptions,
      ...options,
      fetchClient: async (input, init) => {
        const url = new URL(input.toString())
        urls.push(url)
        const count = urls.length
        // As from a network: never within the same task as the request.
        await new Promise((resolve) => setTimeout(resolve, 0))
        return respond(url, count, init)
      },
    })
    stream.subscribe(async (batch) => {
      for (const message of batch) {
        if (isChangeMessage(message)) {
          ids.push(message.value.id)
          await onRow?.(message.value.id)
        } else if (
          isControlMessage(message) &&
          message.headers.control === `up-to-date`
        ) {
          upToDateCount++
        }
      }
    })
    const summary = () =>
      urls.map((url) => ({
        offset: url.searchParams.get(`offset`),
        live: url.searchParams.get(`live`) === `true`,
      }))
    return { stream, urls, ids, summary, upToDateCount: () => upToDateCount }
  }

  it.each([
    [`a network error`, () => Promise.reject(new TypeError(`offline`))],
    [`a 503`, () => Promise.resolve(new Response(null, { status: 503 }))],
  ])(
    `retries a long poll that failed with %s without holding it`,
    async (_, fail) => {
      const { stream, summary } = startStream((_url, count, init) => {
        if (count === 1) return chunk(0, { upToDate: true })
        if (count === 2) return fail()
        if (count === 3) return chunk(0, { upToDate: true })
        return hangUntilAborted(init)
      })

      await vi.waitFor(() => expect(summary()).toHaveLength(4))

      // The answer to the retry reconnects the stream, then it is live again.
      expect(summary()).toEqual([
        { offset: `-1`, live: false },
        { offset: `0_0`, live: true },
        { offset: `0_0`, live: false },
        { offset: `0_0`, live: true },
      ])
      expect(stream.isConnected()).toBe(true)
    }
  )

  it.each([
    [`failed`, {}, () => new Response(null, { status: 503 })],
    [`timed out`, { liveRequestTimeoutMs: 20 }, hangUntilAborted],
  ])(
    `repeats a long poll that %s when retryWithLongPoll is set`,
    async (_, options, giveNoAnswer) => {
      const { urls, summary } = startStream(
        (_url, count, init) => {
          if (count === 1) return chunk(0, { upToDate: true })
          if (count === 2) return giveNoAnswer(init)
          return hangUntilAborted(init)
        },
        { ...options, retryWithLongPoll: true }
      )

      await vi.waitFor(() => expect(urls.length).toBeGreaterThanOrEqual(3))

      expect(summary()[1]).toEqual({ offset: `0_0`, live: true })
      expect(urls[2].toString()).toBe(urls[1].toString())
    }
  )

  it(`sends the first request with the live parameter of the stream's URL`, async () => {
    const { summary } = startStream(
      (_url, count, init) =>
        count === 1 ? chunk(0, { upToDate: true }) : hangUntilAborted(init),
      { url: `${shapeUrl}?live=true` }
    )

    await vi.waitFor(() => expect(summary()).toHaveLength(2))

    expect(summary()[0]).toEqual({ offset: `-1`, live: true })
  })

  it(`does not hold the request onError retries`, async () => {
    const { stream, summary } = startStream(
      (_url, count, init) => {
        if (count === 2) return new Response(null, { status: 401 })
        if (count <= 3) return chunk(0, { upToDate: true })
        return hangUntilAborted(init)
      },
      { onError: () => ({}) }
    )

    await vi.waitFor(() => expect(summary()).toHaveLength(4))

    expect(summary().map(({ live }) => live)).toEqual([
      false,
      true,
      false,
      true,
    ])
    expect(stream.isConnected()).toBe(true)
  })

  it(`restarts the request onError retries when its body stalls`, async () => {
    const { stream, summary } = startStream(
      (_url, count, init) => {
        if (count === 2) return new Response(null, { status: 401 })
        if (count === 3) {
          const { headers } = chunk(0, { upToDate: true })
          return new Response(new ReadableStream(), { status: 200, headers })
        }
        if (count === 5) return hangUntilAborted(init)
        return chunk(0, { upToDate: true })
      },
      { onError: () => ({}), liveRequestTimeoutMs: 100 }
    )

    await vi.waitFor(() =>
      expect(summary().slice(0, 5)).toEqual([
        { offset: `-1`, live: false },
        { offset: `0_0`, live: true },
        { offset: `0_0`, live: false },
        { offset: `0_0`, live: false },
        { offset: `0_0`, live: true },
      ])
    )
    expect(stream.isConnected()).toBe(true)
  })

  it(`counts the errors of a plain retry apart from those of long polls`, async () => {
    const rounds = 60
    const onError = vi.fn(() => ({}))
    let failPlain = false
    const { urls } = startStream(
      (url) => {
        if (url.searchParams.has(`live`)) {
          failPlain = true
          return new Response(null, { status: 503 })
        }
        if (failPlain) {
          failPlain = false
          return new Response(null, { status: 401 })
        }
        return chunk(0, { upToDate: true })
      },
      { onError }
    )

    // Every plain request that onError repairs is a recovery, so more of them
    // than the limit on consecutive retries do not end the stream.
    await vi.waitFor(
      () => expect(onError.mock.calls.length).toBeGreaterThan(rounds),
      5000
    )
    expect(urls.length).toBeGreaterThan(3 * rounds)
  })

  it(`starts a new retry budget with a new shape`, async () => {
    const onError = vi.fn(() => {})
    const { summary, stream } = startStream(
      (url, count, init) => {
        const live = url.searchParams.has(`live`)
        // Two long polls fail on the first handle, and one on the next.
        if (count === 2 || count === 4 || count === 7) {
          expect(live).toBe(true)
          return new Response(null, { status: 503 })
        }
        if (count === 5) {
          return new Response(JSON.stringify([]), {
            status: 409,
            headers: { 'electric-handle': `handle-2` },
          })
        }
        if (count === 9) return hangUntilAborted(init)
        return chunk(0, { upToDate: true, handle: count > 5 ? 2 : 1 })
      },
      { onError, backoffOptions: { ...backoffOptions, maxRetries: 2 } }
    )

    await vi.waitFor(() =>
      expect(summary().map(({ live }) => live)).toEqual([
        false,
        true,
        false,
        true,
        false,
        false,
        true,
        false,
        true,
      ])
    )
    expect(onError).not.toHaveBeenCalled()
    expect(stream.isConnected()).toBe(true)
  })

  it(`starts a new retry budget when a subset snapshot moves it to a new shape`, async () => {
    const onError = vi.fn(() => {})
    const lives: string[] = []
    let snapshots = 0
    const { stream } = startStream(
      (url, _count, init) => {
        if (url.searchParams.has(`subset__limit`)) {
          if (++snapshots === 1) {
            return new Response(JSON.stringify([]), {
              status: 409,
              headers: { 'electric-handle': `handle-2` },
            })
          }
          return new Response(
            JSON.stringify({
              metadata: {
                snapshot_mark: 1,
                xmin: `1`,
                xmax: `2`,
                xip_list: [],
                database_lsn: `0`,
              },
              data: [],
            }),
            {
              status: 200,
              headers: chunk(0, { upToDate: false, handle: 2 }).headers,
            }
          )
        }
        const handle = url.searchParams.get(`handle`)
        if (!url.searchParams.has(`live`)) {
          return chunk(0, {
            upToDate: true,
            handle: handle === `handle-2` ? 2 : 1,
          })
        }
        // Two long polls fail on the first handle, and one on the next.
        lives.push(handle!)
        return lives.length === 3 || lives.length === 5
          ? hangUntilAborted(init)
          : new Response(null, { status: 503 })
      },
      {
        log: `changes_only`,
        onError,
        backoffOptions: { ...backoffOptions, maxRetries: 2 },
      }
    )

    await vi.waitFor(() => expect(lives).toHaveLength(3))
    await stream.requestSnapshot({ limit: 1 })

    await vi.waitFor(() =>
      expect(lives).toEqual([
        `handle-1`,
        `handle-1`,
        `handle-1`,
        `handle-2`,
        `handle-2`,
      ])
    )
    expect(onError).not.toHaveBeenCalled()
  })

  it(`drops the rows it had when a stuck catch-up starts over`, async () => {
    const warn = vi.spyOn(console, `warn`).mockImplementation(() => {})
    const { stream } = startStream((url, count, init) => {
      const offset = url.searchParams.get(`offset`)
      if (count === 1) return chunk(0, { upToDate: true, row: true })
      if (offset === `-1`) return chunk(9, { upToDate: true, row: true })
      if (offset === `9_0`) return hangUntilAborted(init)
      return chunk(1, { upToDate: false, row: true })
    })
    const shape = new Shape(stream)

    await vi.waitFor(() => expect(shape.lastOffset).toBe(`9_0`), 5000)
    await vi.waitFor(() => expect(shape.currentRows).toEqual([{ id: 9 }]))
    expect(warn).toHaveBeenCalledWith(
      `[Electric]`,
      expect.stringContaining(`Detected fast retry loop`),
      expect.anything()
    )
    warn.mockRestore()
  })

  it(`sends nothing more once stopped by a subscriber told to start over`, async () => {
    const warn = vi.spyOn(console, `warn`).mockImplementation(() => {})
    const { stream, urls } = startStream((_url, count) =>
      count === 1
        ? chunk(0, { upToDate: true, row: true })
        : chunk(1, { upToDate: false, row: true })
    )
    let sentWhenStopped: number | undefined
    stream.subscribe((batch) => {
      if (
        batch.some(
          (message) =>
            isControlMessage(message) &&
            message.headers.control === `must-refetch`
        )
      ) {
        stream.unsubscribeAll()
        sentWhenStopped = urls.length
      }
    })

    await vi.waitFor(() => expect(sentWhenStopped).toBeDefined(), 5000)
    await new Promise((resolve) => setTimeout(resolve, 50))
    expect(urls).toHaveLength(sentWhenStopped!)
    expect(warn).toHaveBeenCalled()
    warn.mockRestore()
  })

  it.each([
    [`before`, 50],
    [`after`, 0],
  ])(
    `waits out the Retry-After of a prefetch that failed %s it was needed`,
    async (_, rowTakesMs) => {
      const sentAt: number[] = []
      const { ids, urls } = startStream(
        async (url, count, init) => {
          const offset = url.searchParams.get(`offset`)
          if (count === 1) return chunk(0, { upToDate: true })
          if (offset === `0_0`) return chunk(1, { upToDate: false, row: true })
          if (offset === `1_0`) return chunk(2, { upToDate: false, row: true })
          if (offset === `2_0`) {
            sentAt.push(performance.now())
            if (sentAt.length > 1)
              return chunk(3, { upToDate: true, row: true })
            if (rowTakesMs === 0) {
              await new Promise((resolve) => setTimeout(resolve, 50))
            }
            return new Response(null, {
              status: 503,
              headers: { 'retry-after': `1` },
            })
          }
          return hangUntilAborted(init)
        },
        {
          liveRequestTimeoutMs: 200,
          onRow: () =>
            new Promise((resolve) => setTimeout(resolve, rowTakesMs)),
        }
      )

      await vi.waitFor(() => expect(ids).toEqual([1, 2, 3]), 5000)

      expect(sentAt).toHaveLength(2)
      expect(sentAt[1] - sentAt[0]).toBeGreaterThanOrEqual(1000)
      expect(
        urls.filter((url) => url.searchParams.get(`offset`) === `2_0`)
      ).toHaveLength(2)
    }
  )

  describe(`where long polls always fail and plain requests never do`, () => {
    const respondWith = (status: number) => (url: URL) =>
      url.searchParams.has(`live`)
        ? new Response(null, { status })
        : chunk(0, { upToDate: true })
    const longPolls = (summary: Array<{ live: boolean }>) =>
      summary.filter(({ live }) => live)

    it(`spends one retry budget on them`, async () => {
      const onError = vi.fn(() => {})
      const { stream, summary } = startStream(respondWith(503), {
        onError,
        backoffOptions: { ...backoffOptions, maxRetries: 3 },
      })

      await vi.waitFor(() => expect(onError).toHaveBeenCalled())

      expect(stream.error).toMatchObject({ status: 503 })
      expect(longPolls(summary())).toHaveLength(4)
    })

    it(`gives up on onError retries that never repair them`, async () => {
      const warn = vi.spyOn(console, `warn`).mockImplementation(() => {})
      const onError = vi.fn(() => ({}))
      const { summary } = startStream(respondWith(401), { onError })

      await vi.waitFor(
        () =>
          expect(warn).toHaveBeenCalledWith(
            `[Electric]`,
            expect.stringContaining(`onError retry loop exhausted`),
            expect.anything()
          ),
        5000
      )
      warn.mockRestore()

      expect(onError).toHaveBeenCalledTimes(51)
      expect(longPolls(summary())).toHaveLength(51)
    })
  })

  it(`prefetches the chunks a long poll left behind it`, async () => {
    const lastOffset = 5
    // The rows that came with the request for the chunk after them already sent.
    const prefetchedAfter: unknown[] = []

    const { stream, urls, ids, upToDateCount } = startStream(
      (url, count, init) => {
        if (count === 1) return chunk(0, { upToDate: true })
        const offset = Number.parseInt(url.searchParams.get(`offset`)!)
        const live = url.searchParams.get(`live`) === `true`
        if (offset !== lastOffset) {
          return chunk(offset + 1, { upToDate: false, row: true })
        }
        return live
          ? hangUntilAborted(init)
          : chunk(lastOffset, { upToDate: true })
      },
      {
        onRow: (id) => {
          const nextOffset = `${id}_0`
          if (urls.some((u) => u.searchParams.get(`offset`) === nextOffset)) {
            prefetchedAfter.push(id)
          }
        },
      }
    )

    await vi.waitFor(() => expect(upToDateCount()).toBe(2))

    expect(ids).toEqual([1, 2, 3, 4, 5])
    // The first came with the long poll, which prefetches nothing.
    expect(prefetchedAfter).toEqual([2, 3, 4, 5])
    expect(stream.isUpToDate).toBe(true)

    // Only the chunk the long poll itself got was asked for with a long poll,
    // and the others share their URLs with any other client catching up.
    const catchUps = urls.slice(2, 2 + lastOffset)
    expect(catchUps.map((url) => url.searchParams.get(`offset`))).toEqual([
      `1_0`,
      `2_0`,
      `3_0`,
      `4_0`,
      `5_0`,
    ])
    for (const url of catchUps) {
      expect(url.searchParams.has(`live`)).toBe(false)
      expect(url.searchParams.has(`cursor`)).toBe(false)
    }

    // Then the stream is live again.
    await vi.waitFor(() =>
      expect(urls.at(-1)!.searchParams.get(`live`)).toBe(`true`)
    )
  })
})
