import { expiredShapesCache } from './expired-shapes-cache'
import { upToDateTracker } from './up-to-date-tracker'

/**
 * Forgets what the client remembers about every shape from one page load to the
 * next, in memory and in `localStorage`, and drops any save still pending. Call
 * it when a user signs out, after aborting their streams: a stream that is still
 * running records its shape again.
 *
 * The entries hold a digest of each shape's URL, never the URL itself, and
 * dropping them costs the next streams a cache hint at most.
 */
export function clearShapeCaches(): void {
  expiredShapesCache.clear()
  upToDateTracker.clear()
}
