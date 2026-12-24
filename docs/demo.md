# The demo

`crates/trademaster-demo` starts a small world on your machine, lets simulated players
trade in it, attacks it and breaks it, and checks the books. The film is made from the
log of one such run.

## Run it

Needs Docker with 5 GB of memory, the `postgres:18` image, and Rust. The page needs a
browser with WebGL 2.

```sh
demo/run.sh                    # 3,000 players on 4 game servers
demo/run.sh --players 500      # a smaller machine; --help lists every option
```

Open the address it prints and choose a chapter. The chapter runs at that moment. When it
is done, "Watch it explained" plays the scene of the film from what was just recorded on
your machine. The demo starts its own database on the loopback interface and removes it
when you press Ctrl+C. The audit stops the game servers, so it comes last.

## Record the film

Also needs Chromium and ffmpeg.

```sh
demo/record.sh                 # one live run, then the film, about 45 minutes
demo/record.sh run             # only the run
demo/record.sh render LOG      # only the film, from an earlier log
demo/record.sh render LOG 08-01:08-10   # only these spoken lines
```

`demo/recordings` then holds, with the date in each name:

| File | Content |
| --- | --- |
| `trademaster-run-*.jsonl.gz` | The log of the run: the evidence for every picture and number |
| `trademaster-film-*-2160p.mp4`, `*-1080p.mp4` | The film, 60 frames per second, about 12 minutes, drawn at 3840x2160 and reduced from that to 1920x1080. `SCALE=1` draws 1920x1080 only |
| `*-silent.mp4` | The same without voice, music and effects |
| `*.srt` | Subtitles |
| `*.cues.json` | When which line and which sound begins |

The run comes first and the picture later. Headless Chromium draws one frame after the
other from the log, however long each takes, so no frame can be dropped.

Record on a quiet machine: other load on the disk shows up as stalls. The script refuses to
start above a 5-minute load average of 12 unless `FORCE=1` is set.

### The voice

`demo/voiceover/script.md` has every spoken line with its id, and `demo/voiceover/audio` one recording for
each: `01-01.mp3` to `18-04.mp3`. The film follows them. `web/voice.js` ties each picture to a word of a
line, and the picture waits for that word. Lines without a recording are silent, and their length is
estimated. Silence around the speech is cut off and all lines are brought to the same loudness.

`outdated-clips.json` lists recordings of an older text by their SHA-256. A film with one of them is refused.

Where a word is within its line is estimated from the text. For exact times, put a file `words.json` next to
the recordings with the start of every word in seconds, one number per word of the script:
`{"01-01": [0.0, 0.31, 0.55]}`.

Music and effects are computed by `src/score.rs` and get quieter under the voice.

### The numbers of chapter 15

They come from the separate [load test](load-testing.md), not from the run behind the pictures, and the
screen says so. Write them to `demo/voiceover/scale-results.json`:

```json
{
  "machine": "...", "settings": "...", "date": "YYYY-MM-DD",
  "scaling_players": 0,
  "scaling": [{ "pods": 1, "calls_per_second": 0 }, { "pods": 2, "calls_per_second": 0 }],
  "players": [{ "players": 0, "pods": 0, "calls_per_second": 0, "p99_ms": 0, "note": "..." }],
  "endurance": {
    "minutes": 0, "players": 0, "servers_killed": 0, "connections_cut": 0, "rolling_updates": 0,
    "database_faults": 0, "confirmed_changes": 0, "lost": 0, "duplicated": 0
  }
}
```

| Field | Meaning | Where |
| --- | --- | --- |
| `machine` | Processor | Every shot |
| `settings` | What the numbers depend on, in one sentence: what shared the machine, and durability | Every shot |
| `date` | Day of the test | Every shot |
| `scaling_players` | Players of the scaling test, who do not pause between calls | 15-02 |
| `scaling` | At least two steps with a growing number of server processes; `calls_per_second` of all together | 15-02, one bar each |
| `players` | One to three results with players who pause, side by side. `players` online at once, `pods`, `calls_per_second`, `p99_ms`, and a `note` of a few words on what the result is | 15-03 |
| `endurance` | The long run with faults. `connections_cut`: times all connections were cut or went silent. `rolling_updates`: times every server was replaced. `database_faults`: restarts and kills. `confirmed_changes`: compared with the database at the end. `lost`: coins missing. `duplicated`: items that exist too often | After 15-03 |

Every field is needed, unknown ones are refused, and rates, players and latencies cannot be zero. Faults,
`lost` and `duplicated` can: the film shows what the file says, and a loss in red. Without the file the
film is not finished. Calls per second are rounded down and latencies up. Nothing is multiplied or estimated.

**The film does not say what did not happen.** Lines that state a result, such as "each sword was
delivered exactly once", are tied to the check of that chapter. If it failed in this run, rendering
stops and names the line. `DRAFT=1` renders anyway and marks every frame.

## What is real

- **Every light that crosses the water is one call to the engine** by a simulated player, at the time and
  with the result it had. None are added or left out. Gold lights change something, pale
  ones only read, red ones were refused. A light takes about a second to cross, the call
  itself a few hundredths of one.
- The log does not say who made a read, so its light starts at some player of the right server.
- **The strip at the bottom** is counted by `src/ledger.rs` from the raw tables, twice a
  second, without the engine. It compares the gold in all wallets and escrows with the ledger, and
  the swords that exist with those the event log says were made. It turns red when they
  differ, and says so when it cannot count.
- **The balance** in the middle tips by the amount of gold that is missing or too much.
- **The Rust code on screen** is cut from the source of the demo when it is built (between `// film:`
  and `// cut`). Only line breaks change, and `.await?` is written at the call. The Python and Node.js
  lines are those of the README; a test compares them.
- **Replays** use the recorded times and say how many times slower or faster they are shown.
- In the interactive version, a sentence such as "No call was lost" is only shown when the
  chapter's check held. Otherwise it says "This did not hold in this run".

Not real: windows, crests, towns and names. The engine knows ids. A game draws the rest, and here the
demo does. The picture of two worlds in the chapter on scaling is a drawing, and says so.

## Chapters

`src/story.rs` and `src/chapters.rs` have the code. The numbers are the chapters of the film; 1, 2 and
18 are the introduction, how to read the picture, and the end.

| Chapter | Film | What happens | Proof |
| --- | --- | --- | --- |
| `day` | 3 to 7 | A sword is made, traded, auctioned, engraved, locked and traced; then the operators' tools, events, languages | Every call and its answer |
| `dupe` | 8 | Two processes send the same sword to two people at the same instant, 2,000 times, first in the naive version, then in TradeMaster | Each sword delivered exactly once, counted in the item table |
| `retry` | 9 | A payment is sent and its connection cut 12 ms later. Then it is sent five times with the same key, and the key once with another amount | One transaction id, one debit; `IdempotencyConflict` |
| `kill` | 10 | SIGKILL to a server 24 ms after it sent a trade to the database. Its players move to the others, which repeat every open call with its old key | No key took effect in more than one transaction |
| `database` | 11 | SIGKILL to every PostgreSQL process, then a restart | Every change confirmed before is still there |
| `rolling` | 12 | Every server is drained, stopped and replaced | Calls answered meanwhile, and unexpected errors |
| `sellers` | 13 | A herb sold for 22 times the usual price; money sent in a circle | Payout held, two flags; also how many ordinary players were flagged |
| `stolen` | 14 | The stolen sword is sold twice, then unwound newest first | The victim has it, and every purse is as before |
| `scale` | 15 | Players without pauses on 1, 2, 4 and 8 servers. The film shows the picture of this run and the numbers of the load test; the interactive version shows the numbers of the run | Measured calls per second |
| `tamper` | 16 | The ledger is edited by hand (refused), then a balance (found) | The counter shows exactly the amount; the audit names the wallet by its id |
| `audit` | 17 | The servers stop. The notes each kept of what its players were told are compared with the database, as in the [load test](load-testing.md) | No difference |

`dupe` needs `day`, `stolen` needs `dupe`, and `tamper` needs `sellers`.

### The naive version

`src/naive.rs` keeps a quantity per player and item, checks it, and writes the new quantity,
inside a transaction. That is how such code usually looks at first, for example when an ORM saves an
object. At PostgreSQL's default isolation level both transactions read "1" before either writes. It
gets the same processes, number of connections, items and timing as TradeMaster.

Every sword has an owner of its own. Transfers of one account wait for each other, so 2,000 swords of one
owner would measure one busy account instead (see the hot spots in [load-testing.md](load-testing.md)).

The naive version is not the best one can write by hand. `SET qty = qty - 1 WHERE qty >= 1`, a row lock or
`SERIALIZABLE` with retries would each fix this bug. The attack is also built to hit: both requests start
within microseconds of each other.

## Features and where they appear

| Feature | Where |
| --- | --- |
| Mint, split, merge | `day`: loot |
| Crafting with materials, tool and fee | `day`: craft |
| Trades with revisions, reset of confirmations, atomic swap | `day`: trade |
| Auctions: deposit, search, bids, refund, soft close, tax, buyout, prepare and commit | `day`: auction |
| Paid, free and expiring currency, several currencies, spending order | `day`: wallet |
| Binding, custom locks, metadata | `day`: keep |
| Item history, rejected attempts | `day`: trace |
| Template rules, trading pause, chargeback, erasure, operator and reason | `day`: tools |
| Outbox events | `day`: events |
| Rust, Python, Node.js | `day`: languages |
| Row locks and typed errors | `dupe` |
| Idempotency keys | `retry`, `kill` |
| `Busy` and retries, durability | `kill`, `database` |
| Any number of servers | `rolling`, `scale` |
| Payout holds, risk rules and flags | `sellers` |
| Strict rollback | `stolen` |
| Append-only history, invariant audit | `tamper`, `audit` |
| Commit hooks, in-memory engine, admin CLI, worker, Kubernetes, quarantine, price baselines, archival | Named in the interactive version, not shown |
| Compensating rollback, the other five risk rules, PgBouncer, balance checkpoints, trade and listing caps | Not in the film; see the README |

## What it does not prove

- **No capacity figure.** Players, servers and database share one machine, with no real network.
  The rates hold for that machine and that minute. See [load-testing.md](load-testing.md).
- **Nothing about failover.** The database restarts on its own disk. A lost disk needs
  replicas and backups, which the demo does not have.
- **Nothing about real players.** The simulated ones act at random. That is also why the risk
  rules flag some of them: they buy at any price.
- **The ledger's guard is no lock against its owner.** It refuses edits, also from the user who owns the
  database, but that user could remove it on purpose. The audit is there for that.
- **Nothing about long operation.** A run takes about 20 minutes and starts with an empty database.
- **Nothing about power loss.** SIGKILL tests recovery from the log, not a disk or an operating
  system that fails.
- The rolling update replaces processes with the same build. It does not test an upgrade between
  versions.

## The log

One JSON object per line: `t` is milliseconds since the start, `k` the kind.

| Kind | Meaning |
| --- | --- |
| `setup`, `boot`, `end` | Machine and settings, progress of the start, failed chapters |
| `op` | One call of a simulated player: server `s`, operation `o`, player `p`, other player `q`, gold `g`, item `i`, milliseconds `d`, retries `r`, result `c`; `from` and `key` when another server finished it |
| `busy` | How often a server was asked to retry |
| `srv`, `home` | State of a server; players that moved to it |
| `db` | Killed, starting, up again with its own log lines |
| `sum` | One independent count |
| `call` | One call of the story with its complete answer or error |
| `duel` | One round of the attack: start, end and result of both attempts |
| `mark`, `chapter`, `proof` | Moments the film refers to, chapters, and their checks |
| `problem` | Anything unexpected |
