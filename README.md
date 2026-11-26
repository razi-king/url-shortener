# 🔗 URL Shortener with Analytics

[![CI](https://github.com/razi-king/url-shortener/actions/workflows/ci.yml/badge.svg)](https://github.com/razi-king/url-shortener/actions/workflows/ci.yml)
![Go](https://img.shields.io/badge/Go-1.23-00ADD8?logo=go)
![Redis](https://img.shields.io/badge/Redis-cache--aside-DC382D?logo=redis)
![Kafka](https://img.shields.io/badge/Kafka-click%20events-231F20?logo=apachekafka)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)

**Live demo:** https://razi-king.github.io/url-shortener/ (demo mode in the browser; `?api=<url>` for a deployed backend)

The classic system-design question, built properly: short codes that never collide, redirects that rarely touch the database, and click analytics that never slow a redirect down.

```
WRITE   POST /api/v1/links → Postgres SEQUENCE n → (n·A + B) mod 62⁷ → base62 → "k3X9aQz"
READ    GET /k3X9aQz → Bloom filter → Redis (cache-aside, negative caching, jittered TTL) → Postgres → 302
CLICKS  redirect → non-blocking buffer → batches of ≤500 → Kafka "clicks" (key = code)
        → analytics consumer → micro-batch → Postgres upserts + HyperLogLog unique visitors
```

| Data structure / technique | Why | Measured |
|---|---|---|
| Base62 + bijective scramble of a counter | 7 chars = 3.5 trillion codes, zero collisions, not guessable in sequence | 200,000 codes, 0 collisions, round-trip verified |
| Bloom filter (1%, k = 7) | unknown codes rejected before Redis/Postgres | 0.99% false positives; 1.1 MB vs ~53 MB for a map of 1M codes |
| HyperLogLog (p = 10) | unique visitors in 1 KB per link, mergeable | 100,000 visitors estimated within 3.9% |
| Top-K min-heap | top referrers in O(n log k) | |
| Micro-batching + upserts | 500 clicks → ~80 DB writes | |
| 302 (not 301) + `no-store` | every click is counted; links can change | |

## Run

```bash
docker compose up --build    # Postgres, Redis (LRU), Kafka, api, analytics → http://localhost:8080
curl -X POST localhost:8080/api/v1/links -d '{"url":"https://github.com/razi-king"}'
curl -i localhost:8080/<code>                   # 302
curl localhost:8080/api/v1/links/<code>/stats   # clicks, uniques, 14-day series, top referrers
```

Without any env vars it runs in one process with in-memory storage and bus: `go run ./cmd/shortener`.

---
Built by **Razi King** · travel-tech & backend series: [search](https://github.com/razi-king/flight-search-aggregator) · [booking](https://github.com/razi-king/booking-engine) · [microservices](https://github.com/razi-king/go-microservices) · [gateway](https://github.com/razi-king/api-gateway) · [fare alerts](https://github.com/razi-king/fare-alerts)
