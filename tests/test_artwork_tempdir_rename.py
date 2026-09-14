"""Renaming an album folder must not strand its __artwork temp dir.

The embed-size cover is downloaded into <album>/__artwork, and that path is
recorded for cleanup at the end of the run. The album folder can then be
renamed once the real sampling rate is known. Cleanup used to try the old
path, find nothing, and say nothing -- leaving __artwork behind.
"""

from unittest.mock import MagicMock

from streamrip.media import artwork
from streamrip.media.album import Album


def test_renamed_album_folder_does_not_leave_artwork_tempdir(tmp_path):
    old = tmp_path / "Artist" / "Album [24B-UnknownkHz]"
    embed_dir = old / "__artwork"
    embed_dir.mkdir(parents=True)
    (embed_dir / "cover123.jpg").write_bytes(b"jpeg")
    artwork._artwork_tempdirs.add(str(embed_dir))

    album = Album.__new__(Album)
    album.folder = str(old)
    album.observed_sampling_rate = 48000
    album.meta = MagicMock()
    album.meta.info.sampling_rate = None
    album.meta.format_folder_path.return_value = "Artist/Album [24B-48kHz]"
    album.config = MagicMock()
    album.config.session.filepaths.restrict_characters = False

    try:
        album._apply_observed_sampling_rate()
        artwork.remove_artwork_tempdirs()
    finally:
        artwork._artwork_tempdirs.clear()

    new = tmp_path / "Artist" / "Album [24B-48kHz]"
    assert new.is_dir(), "the folder should have been renamed"
    assert not (new / "__artwork").exists(), "__artwork was left behind"
