# HTTP Chunking Proxy

Fetches an HTTP response and makes it available as numbered text chunks.

## Endpoints

- `POST /split` - fetch URL and split response
- `GET /chunks/{request_id}/{number}` - retrieve a chunk
- `GET /info/{request_id}` - retrieve request information

Chunks are stored temporarily in memory.
