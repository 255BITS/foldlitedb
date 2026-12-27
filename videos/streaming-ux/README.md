# A streaming dashboard with Foldlite DB

[Watch the video](foldlitedb-streaming-ux.mp4) · [Captions](foldlitedb-streaming-ux.vtt) · [Chapters](chapters.json) · [Narration source](story.json)

![Video poster](poster.jpg)

The 1080p walkthrough runs 5 minutes 50 seconds. Follow a latency observation
from an immutable document through map, group and reduce to a keyed browser
update. The 12 chapters cover snapshot and change pagination, server-sent
events (SSE), reconnecting, cache reconstruction, stable document identities
and ordered catalogue folds. English captions appear on screen and as a
selectable MP4 subtitle track. Download them as
[SRT](foldlitedb-streaming-ux.srt) or [WebVTT](foldlitedb-streaming-ux.vtt).

The demo images come from Chromium running Foldlite DB 0.7.0's bundled
`metrics.wasm` inside a `BrowserDatabase` worker. The
[capture report](verification.json) records the package version, the
module digest checked in both runtimes, all seven stages and the final rows.
The numeric examples illustrate how the view changes. Narration is
synthetic, generated locally with Piper's LJ Speech voice. Sources and font
licenses are in [assets/credits.json](assets/credits.json).

## Run the working demo

From the repository root, install the same wheel used for the recording.
For the interactive demo, you only need Python 3.11+ and a browser.

```sh
python -m venv videos/streaming-ux/.venv
videos/streaming-ux/.venv/bin/python -m pip install foldlitedb==0.7.0
videos/streaming-ux/.venv/bin/python videos/streaming-ux/demo.py
```

Open `http://127.0.0.1:8765`. Click **New observation** twice, then **Pause
connection**. Add three observations while disconnected. Choose **Reconnect**
to catch up from cursor 9 to 12, then add one final observation. The fixture
stops at 13 documents. Restart the server and reload the page to reset it. On Windows,
use `.venv\Scripts\python.exe` in place of `.venv/bin/python`.
To test the current checkout, install `.` in a separate virtual environment.
The server always serves the worker, client and Wasm module from the installed
package so the native and browser hosts use the same build.

The localhost HTTP server is a recording fixture. The integer cursor counts
documents delivered by this example. The browser worker computes its view
locally. The native snapshot and change APIs use their own opaque view cursors.
The capture command verifies both paths.

## Verify and render

A capture needs Playwright and Chromium. The renderer also uses Pillow, Piper
and FFmpeg. From the repository root, run the following commands in order.

```sh
videos/streaming-ux/.venv/bin/python -m pip install -r videos/streaming-ux/requirements.txt
videos/streaming-ux/.venv/bin/python -m playwright install chromium
videos/streaming-ux/.venv/bin/python videos/streaming-ux/demo.py --capture
videos/streaming-ux/.venv/bin/python videos/streaming-ux/render.py
```

Capture runs the actual SSE connection, asserts that latency changes from 20 to
19.5 while checkout remains 100, disconnects at document cursor 9, publishes
three unseen observations, and reconnects through cursor 12 before resuming live
delivery. It also checks complete browser/native state parity, browser replay,
paged native changes, identical named retries, recovery after cache loss,
expired-cursor rejection, and unchanged source-log bytes. It verifies all 13
documents and key states after reloading, and checks layouts down to 390 pixels.
The new worker gets a fresh cursor. Its batch sequence numbers can differ
because the reload ingests one snapshot. Captures and the detailed report go
into ignored `.build/demo/`. A completed render also updates
`verification.json` beside the movie. Recapture after changing the installed
version or metrics module. The renderer checks both before using saved images.

The renderer downloads a checksummed Piper voice once (about 109 MiB), then
synthesizes narration and renders locally using Pillow and the FFmpeg bundled
by `imageio-ffmpeg`. It needs no API keys. Fonts are included with their licenses.
Audio snippets are cached by sentence and synthesis settings. The first three
sentences of the demo chapter introduce the starting snapshot. Each following
sentence advances to the next verified capture. Editing
`story.json` and rerunning regenerates the timing, video, poster, captions, and
chapters. Review the resulting diffs. Synthesis and encoding can vary across
runtimes, so the media bytes may change.

To review stills without encoding the movie:

```sh
videos/streaming-ux/.venv/bin/python videos/streaming-ux/render.py --audio-only
videos/streaming-ux/.venv/bin/python videos/streaming-ux/render.py --preview
```

The contact sheet is `.build/storyboard.jpg`. Full-resolution scene stills and
intermediate audio and video remain in `.build/`.

## Technical sources in this checkout

- The [README](../../README.md) and [design](../../DESIGN.md) explain durability, cache identity, ordered replay and limits.
- The [metrics view](../../views/assembly/examples/metrics.ts) maps readings, accumulates state and computes results.
- The [catalogue view](../../views/assembly/examples/catalogue.ts) processes ordered lifecycle events.
- The [browser client](../../src/foldlitedb/portable_assets/client.js) owns a worker and exposes query, changes, ingest and replay.
- The [streaming helper](../../src/foldlitedb/streaming.py) handles watermark replay, duplicate suppression, bounded queues and gap frames.
- The [telemetry example](../../examples/telemetry.py) demonstrates snapshot pagination, key replacement and cursor recovery.

The example server implements a finite stream. The recovery chapter also
explains the production concerns addressed by `streaming.py`. Its queue and
gap handling are covered by [separate tests](../../tests/test_streaming.py).
