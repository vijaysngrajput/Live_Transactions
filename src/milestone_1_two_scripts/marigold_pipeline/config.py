"""Where this milestone keeps its three files, and the port of the direct link.

Everything a run makes is in one folder: `data/m1/` in the project. Delete it any time.
To use another folder, set MARIGOLD_DATA.
"""

import os
from dataclasses import dataclass
from pathlib import Path

MILESTONE_DIR = Path(__file__).resolve().parent.parent
PROJECT_DIR = MILESTONE_DIR.parents[1]
PORT = int(os.environ.get("MARIGOLD_PORT", "8046"))


@dataclass(frozen=True)
class Paths:
    folder: Path

    @property
    def events_file(self) -> Path:
        """The file between the two scripts. One line per message, only ever added to."""
        return self.folder / "events.log"

    @property
    def place_file(self) -> Path:
        """Where the reader keeps its place: how far into the events file it has read."""
        return self.folder / "reader.place"

    @property
    def database(self) -> Path:
        """The store: a SQLite database in one file, with the dashboard's two tables."""
        return self.folder / "dashboard.db"

    def reset(self) -> None:
        """Start from nothing: no events, no place, no tables."""
        self.folder.mkdir(parents=True, exist_ok=True)
        for path in (self.events_file, self.place_file, self.database):
            path.unlink(missing_ok=True)


def paths(folder: str | Path | None = None) -> Paths:
    return Paths(Path(folder or os.environ.get("MARIGOLD_DATA") or PROJECT_DIR / "data" / "m1"))
