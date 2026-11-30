# Response heads parsed in one pass — 30 November 2026

The [client gap report](client-gap-20261124.md) found response-head parsing to be 8.3% of the client's cycles inclusive at 32 connections. The parser passed over a response's fields several times: once to read them, then `framing` for `Content-Length` and `Transfer-Encoding`, `has_token` for each `Connection` option the client checks, `singleton` for `Upgrade`, and `application_fields` to remove seven control names. The change here captures the controls while the fields are read, as the request reader already does, and stores only the application fields.

On hana it saves **about 1,000 user instructions per response** on every path, lower in all 10 rounds: 5.2% at 32 connections over HTTP, 4.5% at one connection and 3.6% at 32 connections over HTTPS. User cycles fall by 1.5–4.3% by paired median, lower in 6 to 9 of 10 rounds. Client task clock and throughput move within the host's run-to-run spread, so no gain is claimed for them.

The saving is smaller than the profile's 8.3% share because that share included reading the lines themselves, which is unchanged. Only the repeated passes are removed.

## Setup

All measurements ran on [hana](https://github.com/base-rs/base-benchmark/blob/main/hosts/hana.md), an Intel Xeon E3-1240 v6, with Linux 7.2.14 and Rust 1.99.1 and release builds of this benchmark, as in the [client gap report](client-gap-20261124.md). The client ran on CPU 1 and the two-worker Hyper server on CPUs 2 and 3, under base-benchmark's host lock.

The baseline, `main`, is `origin/main` at `d26a8b6`. The candidate is `027faed`, which adds the change. The workload is `GET /hello` with an 11-byte response.

Two kinds of measurement were taken:

- **Interleaved counter runs**, 10 rounds per variant of 3 seconds after 1 second of warmup, with `perf stat` around the client and the server. The variants were main and the candidate, each on the `base-open` and `base-call` paths. Counts are per response, normalized by the server's request count, which includes warmup.
- **The benchmark's own runner**, 7 interleaved repetitions of 5 seconds after 1 second of warmup, over HTTP and HTTPS at 1 and 32 connections. `before-open` and `before-call` run main's executable, so each repetition pairs the candidate with the baseline.

## Results

Paired change against main over the 10 counter rounds, as median and range, with the number of rounds in which the candidate was lower:

| Case | Path | User instructions per response | Change | User cycles | User CPU |
| --- | --- | --- | --- | --- | --- |
| HTTP, 32 connections | `base-open` | 19,130 → 18,128 | −5.2%, 10/10 | −2.0% (−7.3% to +1.4%), 8/10 | −1.3% (−4.2% to +3.8%), 9/10 |
| HTTP, 32 connections | `base-call` | 19,455 → 18,451 | −5.1%, 10/10 | −2.4% (−9.2% to +3.2%), 6/10 | −2.3% (−6.9% to +3.8%), 8/10 |
| HTTP, 1 connection | `base-open` | 22,486 → 21,482 | −4.5%, 10/10 | −1.5% (−8.2% to +1.0%), 7/10 | +1.2% (−6.3% to +3.2%), 4/10 |
| HTTP, 1 connection | `base-call` | 22,811 → 21,807 | −4.4%, 10/10 | −4.1% (−8.6% to +0.9%), 9/10 | −3.8% (−8.0% to +2.1%), 9/10 |
| HTTPS, 32 connections | `base-open` | 28,394 → 27,384 | −3.6%, 10/10 | −2.5% (−7.7% to +4.5%), 8/10 | −3.9% (−7.9% to +7.1%), 7/10 |
| HTTPS, 32 connections | `base-call` | 28,712 → 27,702 | −3.5%, 10/10 | −4.3% (−8.7% to +2.4%), 8/10 | −4.8% (−8.8% to +4.6%), 7/10 |

Each instruction range is within 0.2 percentage points of its median. L1 data-cache misses per response fall by 10 to 28 by median.

In the runner's interleaved repetitions, client user CPU per response fell by 2.3–4.6% by paired median at 32 connections, lower in 6 or 7 of 7 repetitions in each case. At one connection the changes were within noise, since about half of the client's CPU there is kernel time. Paired throughput changes ranged from +0.3% to +9.1%, all within the run-to-run spread.

## Behaviour

The new parser keeps the previous behaviour, including which error is reported when a response has several problems:

- A repeated control is an error only where it is read, so a successful `CONNECT` response still ignores its framing.
- Errors are reported in the order the client reads the controls: framing, then the upgrade checks, then invalid `Connection` options.
- `Connection` removes the fields it names, whether they come before or after it.
- `Host` remains an ordinary response field.

The oracle tests compare the parser with the previous pipeline, now including each control's value or error. They also have new seed responses with nominated fields on both sides of `Connection`, repeated and conflicting framing, an invalid option, and a repeated `Upgrade`.

## Files

The [results](results/response-parse-20261130/) have the counter samples and summaries, the runner's samples, summary, metadata and paired comparison, and the scripts as run.
