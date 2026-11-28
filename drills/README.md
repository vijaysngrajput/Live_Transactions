# The drills

A drill stops a part of the pipeline on purpose, and you count what it cost. Each drill is one command. A notebook calls that same command.

A drill happens at a fixed moment of the **stream**, not of your clock. So everybody gets the same numbers, at any playing speed.

| Drill | Command | What it does |
|---|---|---|
| Stop the reader | `uv run python -m drills.stop_the_reader --milestone 1 --pipeline direct` | The reader is down from 12:20:00 to 12:20:10. Use `--pipeline file` for the pipeline with the events file |
| Crash the reader | `uv run python -m drills.crash_the_reader --milestone 1 --save-place after` | The reader stops between its two lines, three times: on a top-up, a payment and a refund. Use `--save-place before` for the other order |

Two more scripts measure, for the scorecard. They use the two real programs and your computer's clock, so their numbers differ a little from one computer to the next.

| Measurement | Command | Takes |
|---|---|---|
| Fresh | `uv run python -m drills.freshness --milestone 1` | Five minutes: it plays 12:14 to 12:19 at real speed |
| Fast | `uv run python -m drills.load --milestone 1` | Half a minute: a steady rate for four seconds, then twice as fast |

`plan.py` holds what each drill does and when. `milestones.py` finds a milestone's own code, so one drill script works on every milestone.

The drills that stop the store, the broker and the network arrive with the milestones that have those parts.
