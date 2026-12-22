import { defineConfig } from 'vitest/config'

export default defineConfig({
  test: {
    // No globalSetup - don't need Electric server for unit tests
    setupFiles: [`vitest-localstorage-mock`],
    include: [
      `test/up-to-date-tracker.test.ts`,
      `test/storage-access.test.ts`,
      `test/helpers.test.ts`,
      `test/parser.test.ts`,
      `test/snapshot-tracker.test.ts`,
      `test/expired-shapes-cache.test.ts`,
      `test/fetch.test.ts`,
      `test/wake-detection.test.ts`,
      `test/online-event.test.ts`,
      `test/live-body-timeout.test.ts`,
      `test/live-catch-up.test.ts`,
      `test/clear-shape-caches.test.ts`,
      `test/visibility-listener.test.ts`,
      `test/shape-stream-visibility-resume.test.ts`,
      `test/column-mapper.test.ts`,
      `test/shape-stream-state.test.ts`,
      `test/pause-lock.test.ts`,
      `test/static-analysis.test.ts`,
      `test/stream.test.ts`,
      `test/204-no-content.test.ts`,
      `test/model-based.test.ts`,
      `test/pbt-micro.test.ts`,
    ],
    testTimeout: 30000,
    environment: `jsdom`,
  },
})
