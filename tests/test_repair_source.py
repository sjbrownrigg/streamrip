"""`rip repair --source` retries one service's failures and leaves the rest."""

from streamrip.rip.cli import _select_by_source

ITEMS = [
    ("qobuz", "track", "1"),
    ("tidal", "track", "2"),
    ("qobuz", "album", "3"),
    ("deezer", "track", "4"),
]


def test_no_source_selects_everything():
    selected, left = _select_by_source(ITEMS, ())
    assert selected == ITEMS
    assert left == []


def test_one_source_selects_only_that_service():
    selected, left = _select_by_source(ITEMS, ("tidal",))
    assert selected == [("tidal", "track", "2")]
    assert [i[2] for i in left] == ["1", "3", "4"]


def test_several_sources_and_case_insensitive():
    selected, left = _select_by_source(ITEMS, ("Tidal", "DEEZER"))
    assert [i[2] for i in selected] == ["2", "4"]
    assert [i[2] for i in left] == ["1", "3"]


def test_a_source_with_no_failures_selects_nothing():
    selected, left = _select_by_source(ITEMS, ("soundcloud",))
    assert selected == []
    assert left == ITEMS
