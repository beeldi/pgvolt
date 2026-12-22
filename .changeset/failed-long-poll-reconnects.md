---
'@electric-sql/client': patch
---

The retry of a failed long poll is a plain request, so a client that lost its connection reports `isConnected()` as soon as the server answers, where it used to wait out the server's long-poll timeout on a quiet shape. A live stream that gets more than one chunk also asks for the rest with plain requests, which are prefetched and can be shared by a CDN. A stream that starts over because its requests made no progress now sends a `must-refetch`, so a `Shape` drops the rows deleted since instead of keeping them.
