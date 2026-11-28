"""The file between the two scripts: only added to, and read from a remembered place."""

from marigold_pipeline import log_file


def test_lines_are_read_in_the_order_they_were_added(where):
    for line in ("one", "two", "three"):
        log_file.append(where.events_file, line)
    assert [line for line, _ in log_file.read_from(where.events_file, 0)] == ["one", "two", "three"]


def test_the_place_after_a_line_is_where_the_next_line_starts(where):
    log_file.append(where.events_file, "one")
    log_file.append(where.events_file, "two")
    (first, place), (second, end) = log_file.read_from(where.events_file, 0)
    assert (first, place, second, end) == ("one", 4, "two", 8)
    assert [line for line, _ in log_file.read_from(where.events_file, place)] == ["two"]
    assert list(log_file.read_from(where.events_file, end)) == []


def test_reading_takes_nothing_away_so_a_second_reader_gets_everything(where):
    log_file.append(where.events_file, "one")
    assert list(log_file.read_from(where.events_file, 0)) == list(log_file.read_from(where.events_file, 0))


def test_a_line_that_is_still_being_written_is_left_for_next_time(where):
    with open(where.events_file, "w") as f:
        f.write('{"whole": 1}\n{"half":')
    assert [line for line, _ in log_file.read_from(where.events_file, 0)] == ['{"whole": 1}']


def test_a_file_that_is_not_there_yet_has_no_lines(where):
    assert list(log_file.read_from(where.events_file, 0)) == []


def test_the_place_is_kept_in_a_file_and_starts_at_zero(where):
    assert log_file.read_place(where.place_file) == 0
    log_file.save_place(where.place_file, 4321)
    assert log_file.read_place(where.place_file) == 4321
    assert not where.place_file.with_suffix(".new").exists()


def test_lag_is_the_number_of_lines_after_the_place(where):
    for line in ("one", "two", "three"):
        log_file.append(where.events_file, line)
    assert log_file.lines_waiting(where.events_file, 0) == 3
    assert log_file.lines_waiting(where.events_file, 4) == 2
