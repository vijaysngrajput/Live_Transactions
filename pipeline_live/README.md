# The live page

![The live page: the reader was stopped, and 34 transactions are lost](../images/live.png)

Watch the stream play in your browser. Stop the reader. Crash it. Hold the dashboard's number against the answer key, minute by minute.

It runs the real code of [milestone 1](../src/milestone_1_two_scripts/): the same reader, the same events file, the same store.

Marigold Pay is a fictional wallet app. Phones send one message for every top-up, payment and refund. A reader adds them up for a dashboard.

## Start it

**Nothing else needs to be running.** No Docker. From the project folder, once:

```sh
uv sync
```

Then:

```sh
uv run python pipeline_live/server.py
```

Your browser opens http://127.0.0.1:8045 . Press **Play**. The commands are the same on macOS, Linux and Windows.

To use another port: `MARIGOLD_LIVE_PORT=8050 uv run python pipeline_live/server.py`. On Windows: `$env:MARIGOLD_LIVE_PORT=8050; uv run python pipeline_live/server.py`.

## Stop it

Press **Ctrl+C** in its terminal.

Everything it made is in the folder `data/live/`. It touches nothing else. Delete `data/live/` any time.

## What you see

| Part of the page | Shows |
|---|---|
| The five boxes | The pipeline: **Phones → Transport → Processor → Store → Dashboard**. The same five boxes as on every flow page, with live numbers |
| The clock | The time at Marigold Pay. The stream is Friday 27 November 2026, from 11:30 to 13:00 |
| The dashboard number | How much money was paid in the last full minute. What the dashboard says, and what the answer key says |
| The three counts | Lost, counted twice, and in the wrong minute. So far, for the messages sent so far |
| The last ten minutes | Each minute on the dashboard beside the answer key |

## The buttons

| Button | What it does |
|---|---|
| **Play**, **Pause** | Starts and stops the stream's clock. The **Space** key does the same |
| **Stop the reader**, **Start the reader** | Stops the reader script. Start makes a new reader, as if you started the script again. It reads its saved place first |
| **Crash the reader** | The reader dies on the next transaction, between its two lines: counting, and saving its place. A new reader starts at once |
| **Reset** | Deletes the events file, the saved place and the store. The clock goes back to 11:30 |
| **Pipeline** | Which two scripts run. See the table below. A new choice starts from nothing |
| **Speed** | 20, 60 or 200 times faster than real time. At 60, one minute of the stream takes one second |

| Pipeline | Transport | What the reader does |
|---|---|---|
| Two scripts, nothing between | Nothing. The sender hands each message to the reader | It counts the message |
| A file: count, then save the place | The file `events.log` | It counts the transaction, then saves its place |
| A file: save the place, then count | The file `events.log` | It saves its place, then counts the transaction |
| The finished logic | The file `events.log` | The count and the place are saved together. The same transaction twice changes nothing. A payment is put in the minute it happened in |

The finished logic is [finished.py](finished.py): about sixty lines of plain Python. The finished pipeline of the project uses Kafka and Flink. This is a look ahead, with the same three rules.

## Things to try

1. **Nothing between the scripts.** Choose "Two scripts, nothing between". Press Play. Stop the reader for a few seconds, then start it. **Lost** grows while the reader is stopped, and it never comes back.
2. **A file between them.** Choose "A file: count, then save the place". Do the same. Now lines wait in the file. The page says "not counted yet". Start the reader: it reads what it missed, and lost is 0.
3. **A crash, counting first.** With the same pipeline, press "Crash the reader". **Counted twice** goes up by 1 for every crash.
4. **A crash, saving first.** Choose "A file: save the place, then count". Crash it. Now every crash **loses** 1.
5. **The finished logic.** Stop it. Crash it. As often as you like. Let the stream end: 0, 0, 0.

Two things to know.

- **Your numbers are your own.** A button stops the reader at the moment you choose. The drills of milestone 1 stop it at fixed moments of the stream, so they give everybody the same numbers: 4 lost, or 3 counted twice.
- **"Wrong minute" ends at 5 with milestone 1's readers.** Five payments were made by phones with no signal. They reach us late, and the reader puts them in the minute they arrive. Milestone 5 explains them. The finished logic ends at 0.

## Run its tests

From the project folder:

```sh
uv run pytest pipeline_live
```

About fifteen seconds. Each test starts its own server on a free port, with its own data folder.

## Files

| File | Holds |
|---|---|
| `server.py` | The small web server. One thread sends the messages and runs the reader. Python's standard library only |
| `index.html` | The live page |
| `finished.py` | The finished logic, in plain Python |
| `test_live.py` | Tests of the server and the page |
