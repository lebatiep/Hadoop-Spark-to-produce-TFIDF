# Distributed Wikipedia Crawler (`feat/crawler` — Doan Viet)

Fetches Wikipedia pages concurrently from `data/urls/*.txt`:
- Sends compliant `User-Agent` header per Wikimedia policy
- Canonicalizes & deduplicates URLs (strips `#fragment`, resolves redirects)
- Handles network timeouts and HTTP `429`/`5xx` with exponential backoff (`max_retries=3`)
