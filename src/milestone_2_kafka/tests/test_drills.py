"""A drill is one command. These are the commands the notebooks and the README use."""

from drills import crash_the_reader, plan, stop_the_reader
from marigold_pipeline.__main__ import main


def test_the_stop_drill_loses_nothing(where, capsys):
    assert stop_the_reader.main(["--milestone", "2", "--data", where.name]) == 0
    out = capsys.readouterr().out
    assert "lost               0" in out and "readers started                  6" in out


def test_the_crash_drill_counts_sixty_three_twice(where, capsys):
    assert crash_the_reader.main(["--milestone", "2", "--data", where.name]) == 0
    assert "counted twice     63" in capsys.readouterr().out


def test_the_new_drills_happen_at_fixed_moments_of_the_stream():
    one, joins, broken = plan.stop_one_reader(), plan.a_reader_joins(), plan.a_broken_message()
    assert [m.strftime("%H:%M:%S") for m in one.one_reader_down] == ["12:12:00", "12:12:10"]
    assert joins.reader_joins_at.strftime("%H:%M:%S") == "12:20:33" and broken.broken_message


def test_the_commands_of_the_milestone(where, capsys):
    space = ["--space", where.name]
    assert main([*space, "play", "--no-key", "--drill", "stop-one-reader"]) == 0
    out = capsys.readouterr().out
    assert "no key" in out and "wallets seen below zero" in out and "W090: -$34.60" in out
    assert main([*space, "lag"]) == 0
    assert "all          1562        1562     0" in capsys.readouterr().out
    assert main([*space, "dashboard", "--minute", "12:20"]) == 0
    assert "money_per_minute, minute 12:20" in capsys.readouterr().out
    assert main([*space, "compare"]) == 1
