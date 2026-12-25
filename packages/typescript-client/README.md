# TypeScript client (PgVolt / ElectricSQL)

Real-time Postgres sync for modern apps.

> Maintained in [PgVolt](../../README.md), an independent drop-in fork of [ElectricSQL](https://github.com/electric-sql/electric). This client remains wire-compatible with both PgVolt and upstream Electric.

Electric provides an [HTTP interface](https://electric-sql.com/docs/api/http) to Postgres to enable a massive number of clients to query and get real-time updates to subsets of the database, called [Shapes](https://electric-sql.com/docs/guides/shapes). In this way, Electric turns Postgres into a real-time database.

The TypeScript client helps ease reading Shapes from the HTTP API in the browser and other JavaScript environments, such as edge functions and server-side Node/Bun/Deno applications. It supports both fine-grained and coarse-grained reactivity patterns &mdash; you can subscribe to see every row that changes, or you can just subscribe to get the whole shape whenever it changes. The client also supports dynamic options through function-based params and headers, making it easy to handle auth tokens, user context, and other runtime values.

## Install

The client is published on NPM as [`@electric-sql/client`](https://www.npmjs.com/package/@electric-sql/client):

```sh
npm i @electric-sql/client
```

## How to use

The client exports a `ShapeStream` class for getting updates to shapes on a row-by-row basis as well as a `Shape` class for getting updates to the entire shape.

### `ShapeStream`

```tsx
import { ShapeStream } from '@electric-sql/client'

const BASE_URL = 'http://localhost:3000'

// Passes subscribers rows as they're inserted, updated, or deleted
const stream = new ShapeStream({
  url: `${BASE_URL}/v1/shape`,
  params: {
    table: `foo`,
  },
})

// You can also add custom headers and URL parameters
const streamWithParams = new ShapeStream({
  url: `${BASE_URL}/v1/shape`,
  headers: {
    Authorization: 'Bearer token',
  },
  params: {
    table: `foo`,
    'custom-param': 'value',
  },
})

stream.subscribe((messages) => {
  // messages is an array with one or more row updates
  // and the stream will wait for all subscribers to process them
  // before proceeding
})
```

### `Shape`

```tsx
import { ShapeStream, Shape } from '@electric-sql/client'

const BASE_URL = 'http://localhost:3000'

const stream = new ShapeStream({
  url: `${BASE_URL}/v1/shape`,
  params: {
    table: `foo`,
  },
})
const shape = new Shape(stream)

// Returns promise that resolves with the latest shape data once it's fully loaded
await shape.rows

// passes subscribers shape data when the shape updates
shape.subscribe(({ rows }) => {
  // rows is an array of the latest value of each row in a shape.
})
```

### Behind a proxy

An application usually serves its shapes through a proxy of its own, which checks who is asking and sets `table` and `where` itself. In a browser, `url` can then be relative to the page, as in `fetch`:

```typescript
const stream = new ShapeStream({ url: `/api/shape` })
```

The client adds the parameters below to the ones you pass. Forward them unchanged, and keep them in the key of any cache in front of the service. `ELECTRIC_PROTOCOL_QUERY_PARAMS` lists their names, for a proxy written in TypeScript.

| parameter                           | what it says                                                                                                                                                        |
| ----------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `offset`                            | Where in the shape's log to read from. `-1` is the start, `now` skips to the end.                                                                                   |
| `handle`                            | Which generation of the shape the offset belongs to.                                                                                                                |
| `live`                              | `true` when the client has everything, and waits for the next change.                                                                                               |
| `live_sse`, `experimental_live_sse` | `true` to receive live changes as Server-Sent Events. The second is the older name.                                                                                 |
| `cursor`                            | The `electric-cursor` of the last response. It gives each round of live requests its own URL, so that a cache answers one round and not the next.                   |
| `log`                               | `full`, or `changes_only` for a stream that loads its rows through subsets.                                                                                         |
| `subset__*`                         | Which rows a subset asks for: `where`, `params`, `order_by`, `limit` and `offset`. A `POST` request carries them in its body instead.                               |
| `expired_handle`                    | The handle of a generation the service has replaced. The service ignores it: it makes the URL differ from the one a cache may still answer with the old generation. |
| `cache-buster`                      | A random value that gets past any cache, sent when a cache may still answer with an old generation. The service ignores it too.                                     |

With `subsetMethod: 'POST'`, a subset request is a `POST` with a JSON body: forward the method, the body and the `Content-Type` header.

Return the service's status and body as they are, a `409` included: that is how the client learns that a shape was replaced. Keep the `electric-*` response headers as well, and name them in `Access-Control-Expose-Headers` when the page is on another origin. The client reports a `MissingHeadersError` without them.

### React Native / Expo app lifecycle

Metro and Expo resolve the package's `react-native` export for native builds, so standard imports automatically wire React Native `AppState` into `ShapeStream`. If your bundler setup does not resolve the root `react-native` condition, use the explicit `@electric-sql/client/react-native` entrypoint or pass `runtimeVisibility` explicitly. See the [TypeScript client docs](https://electric-sql.com/docs/sync/api/clients/typescript#react-native-and-expo-lifecycle-handling) for details.

### Error Handling

The ShapeStream provides robust error handling with automatic retry support:

#### 1. Stream-level error handler with retry control

The `onError` handler gives you full control over error recovery:

```typescript group=readme
import { ShapeStream, FetchError } from '@electric-sql/client'

const BASE_URL = 'http://localhost:3000'
const getRefreshedToken = () => 'refreshed-token'
const fallbackUserId = 'fallback-user-id'

const stream = new ShapeStream({
  url: `${BASE_URL}/v1/shape`,
  params: { table: `foo` },
  onError: (error) => {
    console.error('Stream error:', error)

    // IMPORTANT: Return an object to keep syncing!
    // Return void/undefined to stop syncing permanently.

    // Note: 5xx errors and network errors are automatically retried,
    // so onError is mainly for handling client errors (4xx)

    if (error instanceof FetchError) {
      if (error.status === 401) {
        // Unauthorized - refresh token and retry
        const newToken = getRefreshedToken()
        return {
          headers: {
            Authorization: `Bearer ${newToken}`,
          },
        }
      }

      if (error.status === 403) {
        // Forbidden - maybe change user context
        return {
          params: {
            table: `foo`,
            where: `user_id = $1`,
            params: [fallbackUserId],
          },
        }
      }
    }

    // Stop syncing for other errors (return void)
  },
})
```

**Critical**: The `onError` callback's return value controls whether syncing continues:

- **Return an object** (even empty `{}`) to retry syncing:
  - `{}` - Retry with same params and headers
  - `{ params }` - Retry with modified params
  - `{ headers }` - Retry with modified headers
  - `{ params, headers }` - Retry with both modified
- **Return void/undefined** to stop the stream permanently

The handler supports async operations:

```typescript
import { FetchError } from '@electric-sql/client'

const refreshAuthToken = async () => 'refreshed-token'

const options = {
  onError: async (error: Error) => {
    if (error instanceof FetchError && error.status === 401) {
      // Perform async token refresh
      const newToken = await refreshAuthToken()
      return {
        headers: { Authorization: `Bearer ${newToken}` },
      }
    }

    return {} // Retry other errors
  },
}
```

**Automatic retries**: The client automatically retries 5xx server errors, network errors, and 429 rate limits with exponential backoff. A `Retry-After` header on the response makes it wait at least that long; the experimental `backoffOptions.maxRetryAfter` sets the longest wait, in milliseconds, the header can ask for. The `onError` callback is only invoked after these retries are exhausted, or for non-retryable errors like 4xx client errors.

**Without `onError`**: If no `onError` handler is provided, non-retryable errors (like 4xx client errors) will be thrown and the stream will stop.

#### 2. Subscription-level error callbacks

Individual subscribers can handle errors specific to their subscription:

```typescript group=readme
stream.subscribe(
  (messages) => {
    // Handle messages
  },
  (error) => {
    // Handle errors for this specific subscription
    console.error('Subscription error:', error)
  }
)
```

Note: Subscription error callbacks cannot control retry behavior - use the stream-level `onError` for that.

#### Common Error Types

Setup errors:

- `MissingShapeUrlError`: Missing required URL parameter
- `InvalidSignalError`: Invalid AbortSignal instance
- `ReservedParamError`: Using reserved parameter names

Runtime errors:

- `FetchError`: HTTP errors during shape fetching (includes `status`, `url`, `headers`)
- `FetchBackoffAbortError`: Fetch aborted using AbortSignal
- `MissingShapeHandleError`: Missing required shape handle
- `ParserNullValueError`: NULL value in a non-nullable column

See the [TypeScript client docs](https://electric-sql.com/docs/api/clients/typescript#error-handling) for more details.

And in general, see the [docs website](https://electric-sql.com) and [examples](https://electric-sql.com/demos) for more information.

## Develop

Install the pnpm workspace at the repo root:

```shell
pnpm install
```

Build the package:

```shell
cd packages/typescript-client
pnpm build
```

## Test

In one terminal, start the backend running:

```shell
cd ../sync-service
mix deps.get
mix stop_dev && mix compile && mix start_dev && iex -S mix
```

Then in this folder:

```shell
pnpm test
```
