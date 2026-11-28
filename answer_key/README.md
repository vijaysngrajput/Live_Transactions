# The answer key

The true numbers of the fixed stream, as two files. Money is in whole cents.

| File | Holds |
|---|---|
| `answer_key.json` | The true count and total for every minute and merchant category. The true final balance of every wallet, and how many transactions made it. The one true spend alert |
| `planted_cases.json` | Every planted case and every "looks wrong, is not" case: its moment in the stream, the events involved, what goes wrong in plain words, the wrong number and the right number, the milestone where it is first seen, the milestone that fixes it, and what fixes it |

A transaction belongs to the minute it **really happened** in, whatever the phone's clock said and whenever the phone managed to send it.

The files are written by `uv run python -m generator key`, from code that shares nothing with any pipeline. A test fails when a file is out of date.

**The answer key is never changed to match a pipeline.** If they disagree, the pipeline is wrong, or a case was planted wrong.

A case that says `"measured_in": "milestone N, not built yet"` gets its wrong number when that milestone is built and measured, never before.
