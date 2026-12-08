<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/hero-dark.svg">
  <img alt="m314ss: the right subtitle, in sync. Listens to the video, rejects subtitles from other films, and fixes late, drifting and cut ones." src="docs/hero-light.svg">
</picture>

[![Release](https://img.shields.io/github/v/release/m314dev/m314ss)](https://github.com/m314dev/m314ss/releases)
[![Go Reference](https://pkg.go.dev/badge/github.com/m314dev/m314ss.svg)](https://pkg.go.dev/github.com/m314dev/m314ss)
[![License: MIT](https://img.shields.io/github/license/m314dev/m314ss)](LICENSE)

**Does this subtitle actually match this video?**

`m314ss` is a Go library and CLI for verifying and synchronizing subtitles against the **actual audio of a video**.

Give it a video and an SRT and it will try to determine whether the subtitle is really synchronized with that video. If it is, m314ss also calculates the timing offset and fixes it automatically.

It doesn't need filenames, release names, hashes, or metadata to make that decision.

It listens to the video.

<img alt="Four real m314ss runs on one film: a subtitle 4.6 s late is synced, one timed for 25 fps is synced, one timed for a broadcast with an ad break is synced in two parts, and another film's subtitle is rejected." src="docs/demo.svg">

## The idea

A subtitle that belongs to a video should have a relationship with its audio: subtitle cues tend to begin around moments where speech begins.

m314ss extracts speech onsets from the video's audio and compares them with the subtitle cue timings.

But simply counting how many cues land near speech isn't reliable. Different movies have very different amounts of dialogue, music, noise, overlapping speech, etc.

Instead, m314ss searches thousands of possible timing offsets and looks at the **shape of the entire search**.

A real match tends to produce a clear spike around one particular offset.

A wrong subtitle tends to produce noise without a convincing winner.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/spike-dark.svg">
  <img alt="Hit rate against shift for one film. Its own subtitle, 4.6 s late, peaks at 71% at minus 4.5 s over a 19% chance level. Another film's subtitle never passes 30% and has no clear peak." src="docs/spike-light.svg">
</picture>

m314ss measures how far the winning offset stands out from the normal background (`sigma`) together with how much it improves over chance (`lift`). Both have to pass the acceptance threshold before the subtitle is considered a match.

If it passes, the winning offset is also the amount needed to synchronize the subtitle.

So the same algorithm answers both questions:

> **Does this subtitle match the video?**
> **If yes, how much should it be shifted?**

## Quick start

The only external dependency is **FFmpeg** available on `PATH` (or given with `-ffmpeg <path>`).

Prebuilt binaries for Linux, macOS and Windows (amd64 and arm64, plus armv7 on Linux) are on the [releases page](https://github.com/m314dev/m314ss/releases). Or use a package manager:

```bash
# macOS and Linux (Homebrew)
brew install m314dev/tap/m314ss

# Windows (Scoop)
scoop bucket add m314dev https://github.com/m314dev/scoop-bucket
scoop install m314ss

# with a Go toolchain
go install github.com/m314dev/m314ss/cmd/m314ss@latest
```

The Docker image already has FFmpeg:

```bash
docker run --rm -v "$PWD:/data" ghcr.io/m314dev/m314ss -srt subtitle.srt -video movie.mkv
```

Then:

```bash
m314ss -srt subtitle.srt -video movie.mkv
```

If the subtitle matches, m314ss applies the detected offset and writes the synchronized subtitle.

If it doesn't match, it is rejected.

No subtitle provider or API key is needed for this mode.

## Finding subtitles automatically

m314ss can also search for subtitles and run every candidate through the same audio verification.

Currently supported:

* SubDL
* OpenSubtitles

For example:

```bash
export SUBDL_API_KEY=...

m314ss \
  -tmdb 1396 \
  -s 1 \
  -e 1 \
  -lang ar \
  -video Breaking.Bad.S01E01.mkv
```

If a candidate passes verification, m314ss writes:

```text
Breaking.Bad.S01E01.ar.srt
```

already synchronized to the video.

You can also search using IMDb:

```bash
m314ss \
  -imdb tt0903747 \
  -s 1 \
  -e 1 \
  -lang en \
  -video episode.mkv
```

or title/year:

```bash
m314ss \
  -title "Movie Name" \
  -year 2024 \
  -lang en \
  -video movie.mkv
```

SubDL and OpenSubtitles are intentionally just **sources of candidates**.

They help m314ss find subtitles, but they are not what decides whether a subtitle is correct.

The audio matcher does.

## How matching works

m314ss samples the video's audio using FFmpeg, keeps the speech band (200 to 3500 Hz) and extracts sparse **speech onset timestamps** using an energy-based VAD.

For longer videos it samples multiple windows across the runtime instead of decoding the entire file.

For each subtitle candidate:

1. Parse its cue start timestamps.
2. Slide those timestamps from **-120s to +120s**.
3. Test offsets in **50ms steps**.
4. Count cue starts that fall within **350ms** of a detected speech onset.
5. Measure the score across every tested offset.
6. Find the strongest offset, then fine-tune it by the median gap between the cues and the speech onsets nearest them.
7. Compare that peak against the background distribution.
8. Repeat with the timestamps scaled by each framerate ratio (23.976, 24, 25) and keep the sharpest peak.
9. Look for parts that need another offset (see below).

The result contains:

```text
Scale
Offset
HitRate
Baseline
StdDev
Sigma
Lift
```

The important part is that m314ss doesn't trust `HitRate` by itself.

A noisy or dialogue-heavy video can produce lots of accidental matches even with the wrong subtitle.

Instead:

```text
sigma = (best hit rate - baseline) / standard deviation
```

A genuine match should produce an offset that stands out clearly from all the alternatives.

The current matcher requires both:

```text
Sigma >= 6.5
Lift  >= 0.05
```

before accepting the subtitle.

## What m314ss can fix

m314ss corrects **constant timing offsets** and **framerate drift**.

If the entire subtitle is consistently 4.7 seconds late, the matcher detects that and shifts every cue accordingly.

If the subtitle was timed for a 25 fps cut and the video is 24 fps, it starts in sync and ends minutes out. That is not an offset problem, so the matcher also tries every ratio of 23.976, 24 and 25 fps and keeps whichever gives the sharpest peak. The cue times are scaled by that ratio before the offset is applied.

It also fixes subtitles timed for **another cut** of the video: an ad break in the broadcast it was timed on, or a scene this video doesn't have, moves everything after it. Such a subtitle is right in parts, each part with its own offset:

1. The subtitle is cut in two at every cue, and each side is aligned on its own cues, up to ±10 minutes out (breaks can be long). The cut where the two sides explain the most cues beyond what one offset does is the break. Each side is then cut again the same way, up to 4 parts.
2. A cut has to pay for itself in extra hits, and the offsets either side of it have to be 3 to 400 seconds apart, so a good subtitle stays in one piece.
3. Both sides of every cut have to stand out on their own cues (sigma 5, judged against the offsets within 120 seconds of their own), and the strongest part has to pass the gate a whole subtitle does. That keeps a wrong subtitle from being stitched together out of lucky stretches, and lets a cut subtitle through even when no single offset fits enough of it.

Parts are only suspected on the sampled audio. When there is a suspect, the whole audio is decoded once (per video) to place them, so most subtitles never pay for it. A subtitle just under the gate gets the same second look, since the sampled windows can miss the speech it times.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/results-dark.svg">
  <img alt="91.5% of late or early subtitles synced, 91.7% of wrong-frame-rate subtitles synced, 88.4% of subtitles with an ad break synced, 0 of 1,602 wrong subtitles accepted." src="docs/results-light.svg">
</picture>

Tested on 893 titles that were never used for tuning, with a copy of each title's own subtitle shifted, stretched, or cut by an inserted ad break. On the 758 titles whose own subtitle matched, 91.5% of shifted copies, 91.7% of stretched copies and 88.4% of ad-break copies came out usable (90% of the cues within 0.5 s of the original), and none of 1602 subtitles of other titles got through.

## Use as a Go library

```bash
go get github.com/m314dev/m314ss
```

The package name is `subtitles`:

```go
import subtitles "github.com/m314dev/m314ss"
```

To verify and synchronize an existing SRT:

```go
result, fixed, err := subtitles.Sync(videoPath, srtBytes)
if err != nil {
    // subtitle did not match, or another error occurred
}
```

You can also analyze the video once:

```go
speech, err := subtitles.Listen("movie.mkv")
```

and then test many subtitle candidates against it:

```go
for _, candidate := range candidates {
    result, fixed, err := speech.Match(candidate)
    if err != nil {
        continue
    }

    if result.Matched() {
        // this subtitle matches the video
    }
}
```

Audio extraction is the expensive part. Once the video has been analyzed, testing additional subtitle candidates is cheap.

## Using subtitle sources

The SubDL and OpenSubtitles clients live in their own package, [subapi](https://github.com/m314dev/subapi):

```go
import "github.com/m314dev/subapi"
```

```go
speech, err := subtitles.Listen("episode.mkv")
if err != nil {
    log.Fatal(err)
}

client := subtitles.Client{
    Sources: []subapi.Source{
        &subapi.SubDL{
            APIKey: subdlKey,
        },
        &subapi.OpenSubtitles{
            APIKey:   osKey,
            Username: username,
            Password: password,
        },
    },

    Speech: speech,
}

result, err := client.Fetch(ctx, subapi.Query{
    TMDBID:  1396,
    Season:  1,
    Episode: 1,
    Lang:    "ar",
})

if errors.Is(err, subtitles.ErrNoMatch) {
    // candidates were found, but none convincingly matched the video
}
```

Additional subtitle providers can be added by implementing the `subapi.Source` interface.

## HTTP service

m314ss can also run as an HTTP service:

```bash
m314ss -serve :8081
```

Endpoints:

```text
POST /subtitle
GET  /health
```

The `-serve` path handles SIGINT/SIGTERM gracefully: on a stop signal it stops
admitting new requests (`503`), cancels every in-flight batch context so
downloads and verification abort through their contexts, and drains the worker
pools within a 5 second budget before the process exits. `GET /health` reports
`"accepting": true|false` together with the active concurrency/coalesce/breaker
configuration.

The client can analyze the video locally and send only the resulting onset/window data to the server.

### Batch verification (`POST /subtitle`)

`POST /subtitle` is a concurrent, isolated, converging batch verifier. One
request can fan out across several languages and many candidates; the first
candidate that passes the audio gate wins the whole batch, and every other
in-flight download is cancelled and released.

Request fields (at least one language is required):

| JSON field | Meaning |
| --- | --- |
| `lang` | Legacy single language, e.g. `"ar"`. |
| `langs` (alias `languages`) | Languages to fan out across, in priority order. |
| `onsets`, `windows` | Speech data from `Listen`; with no onsets the first downloaded candidate is accepted unverified. |
| `max_candidates` (alias `candidate_limit`) | Total candidates dispatched after dedup and caps. |
| `max_per_source` (aliases `per_source_limit`, `max_candidates_per_source`) | Candidates taken from one source per language query. |
| `max_per_lang` | Candidates dispatched for one requested language. |
| `max_tries` | Legacy per-source cap; used as `max_per_source` when that is unset. |
| `concurrency` (aliases `workers`, `parallelism`) | Per-request worker cap; server default 4, clamped to 64. |
| `tmdb_id`, `imdb_id`, `title`, `year`, `season`, `episode` | Query identity passed to every source. |
| `translate`, `tone` | Opt-in translation fallback (needs a SubDL Pro key). |

Guarantees:

* **One download per candidate per request.** Candidates are keyed by source
  plus the source's candidate id (or source plus release name when there is no
  id), so a duplicate entry or the same candidate returned for two languages is
  downloaded once.
* **2 second cross-request coalescing.** Byte-canonical identical requests
  inside the window share one batch: concurrent duplicates join the in-flight
  run instead of hitting the sources again, and a request that arrives after
  completion replays the retained result. Joiners/replays get
  `"coalesced": true`; exactly one concurrent caller is the leader. The window
  is `DefaultCoalesceWindow` (2s) and is configurable via
  `subtitles.Config{CoalesceWindow: ...}`; a negative value disables it.
* **Limited concurrency and early convergence.** Workers run under the
  request/server cap (default 4). A verified winner cancels the batch context;
  in-flight fetches abort and queued tasks are skipped, and the pool is drained
  before the response is written.
* **Source failure isolation and breaker.** A failed `Find`, download or
  verification is recorded in `batch.errors` and the per-source counters; it
  never turns the whole batch into a `502` while another source can produce a
  winner. One source with **3 consecutive failures** is tripped for the rest
  of that request — its remaining candidates are skipped and counted in
  `skipped_breaker`/`skipped_candidates`; a success resets the streak
  (`Config.FailureLimit`, default 3).

A success response keeps the original flat fields (`srt`, `source`, `release`,
`offset`, `scale`, `sigma`, `hit_rate`, `baseline`, `verified`, `lang`, ...)
for compatibility and adds an envelope with the winner in `results` and full
diagnostics in `batch`:

```json
{
  "ok": true, "status": "matched", "coalesced": false,
  "source": "fake-source", "release": "Movie.S01E01.19.real.srt", "lang": "en",
  "sigma": 9.4,
  "results": [ { "source": "fake-source", "release": "Movie.S01E01.19.real.srt", "lang": "en" } ],
  "batch": {
    "languages": ["en"], "concurrency": 4,
    "candidates_discovered": 20, "candidates_planned": 20,
    "downloads": 20, "downloads_ok": 20, "verified": 20,
    "rejected": 19, "matched": 1, "cancelled": 0, "skipped_breaker": 0,
    "elapsed_ms": 187,
    "sources": [
      { "name": "fake-source", "find_calls": 1, "candidates": 20,
        "downloads": 20, "download_errors": 0, "consecutive_failures": 0,
        "tripped": false, "skipped_candidates": 0 }
    ],
    "errors": []
  }
}
```

HTTP status mapping: `200` matched; `400` missing language or malformed JSON;
`404` every candidate was unavailable or rejected (`no_match`); `503` the
service is shutting down or the batch was cancelled by shutdown. Per-source
failures are reported inside the `200`/`404` body rather than as a batch-level
`502`.

### Local acceptance harness (fake sources and fake speech)

The acceptance criteria are verified without real subtitle sites, network or
video files. The `fakesub` package provides a scripted in-process
`subapi.Source` with instrumented peak concurrency, per-candidate download
counts, in-flight gauges and context-aware delays/failures, plus deterministic
grid speech whose matching SRT the real audio matcher accepts. The
`acceptance` package drives the real HTTP handler and `Service` lifecycle:

```bash
# Concurrency cap (peak in-flight == 4), P95 <= 800ms for 20 candidates at
# concurrency 4, early-hit cancellation/release, in-request dedup, 2s
# coalescing (in-flight sharing + replay + TTL clock), the 3-failure source
# breaker with parallel isolation, multi-language fan-out and the <=64MiB
# resident-memory growth budget. Repeat to observe stability:
go test -run TestBatchConcurrency -count=5 ./...

# Graceful shutdown: four 3s downloads in flight -> Shutdown cancels them, the
# POST converges to 503 within 5s, no download remains in flight, and new
# POSTs are refused with 503:
go test -run TestGracefulShutdown -count=5 ./...

# Latency/allocation benchmark for the 20-candidate / concurrency-4 scenario:
go test -bench BenchmarkBatch -benchmem -count=3 ./...
```

`cmd/m314ss` also contains `TestServeBatchDrainsInFlightOnStop`, which drives
the real `-serve` wiring (`serveBatch` -> `subtitles.NewService` ->
`http.Server` -> ordered `Service.Shutdown`/`http.Server.Shutdown`) over a
real TCP listener.

This means the machine holding the video still performs the audio analysis, while the server can handle subtitle providers and keep their credentials centralized.

With `"translate": true` in the request (and a SubDL Pro key on the server), a title with no subtitle in the language asked for falls back to translation. A subtitle in another language is verified against the audio the usual way, then SubDL machine-translates it (told the season and episode, which it needs for a season pack). The translation is checked against the audio too. If it is too thin to pass on its own, it is only returned when its cue times are the verified file's (at least 80% of its cues within 0.1 s). A season pack's id can stand for every episode in it, so a translation of some other episode is dropped, not shipped. Off by default, since each translation costs a credit.

## Current limitations

m314ss is still young and the matcher will continue to be tested and tuned against more material.

Currently:

* SRT subtitles are supported.
* Constant offsets, framerate drift and cuts (up to 4 parts) are corrected.
* The offset search is limited to ±120 seconds for the whole file, ±10 minutes for a part.
* FFmpeg is required.
* Difficult audio can make matching harder.

If you find a case where:

* a correct subtitle is rejected,
* a wrong subtitle is accepted,
* or the calculated offset is wrong,

please open an issue and include as much information about the video/subtitle pair as possible.

Those cases are especially useful for improving the matcher.

## Why `m314ss`?

Because subtitle metadata can tell you what a file *claims* to be.

**m314ss tries to determine whether its timing actually fits the video.**

## License

MIT

