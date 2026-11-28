"""A drill is one command. These are the commands the notebooks and the README use."""

from drills import crash_the_reader, plan, stop_the_reader
from marigold_pipeline.__main__ import main


def test_the_stop_drill_prints_what_was_lost(where, capsys):
    assert stop_the_reader.main(["--milestone", "1", "--pipeline", "direct", "--data", str(where.folder)]) == 0
    out = capsys.readouterr().out
    assert "sent while nobody listened       4" in out and "lost               4" in out


def test_the_stop_drill_on_the_file_loses_nothing(where, capsys):
    stop_the_reader.main(["--milestone", "1", "--pipeline", "file", "--data", str(where.folder)])
    out = capsys.readouterr().out
    assert "lost               0" in out and "counted twice      0" in out


def test_the_crash_drill_counts_three_twice_or_loses_three(where, capsys):
    crash_the_reader.main(["--milestone", "1", "--save-place", "after", "--data", str(where.folder)])
    assert "counted twice      3" in capsys.readouterr().out
    crash_the_reader.main(["--milestone", "1", "--save-place", "before", "--data", str(where.folder)])
    assert "lost               3" in capsys.readouterr().out


def test_the_drills_happen_at_fixed_moments_of_the_stream():
    stop, crash = plan.stop_the_reader(), plan.crash_the_reader()
    assert [m.strftime("%H:%M:%S") for m in stop.reader_down] == ["12:20:00", "12:20:10"]
    assert crash.crash_on == ("W098-0001", "W106-0007", "W024-0011")


def test_the_commands_of_the_milestone(where, capsys):
    data = ["--data", str(where.folder)]
    assert main([*data, "play", "--pipeline", "file", "--until", "12:21"]) == 0
    assert "pipeline: sender -> file -> reader, place saved after counting" in capsys.readouterr().out
    assert main([*data, "dashboard", "--minute", "12:20"]) == 0
    out = capsys.readouterr().out
    assert "money_per_minute, minute 12:20" in out and "0 lines behind" in out
    assert main([*data, "compare"]) == 1  # the stream was stopped early, so the dashboard is not the key
    capsys.readouterr()
    assert main([*data, "reset"]) == 0 and not where.database.exists()
