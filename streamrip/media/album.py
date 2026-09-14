import asyncio
import logging
import os
from dataclasses import dataclass
from pathlib import PurePath

from .. import progress
from ..client import Client
from ..config import Config
from ..db import Database
from ..exceptions import NonStreamableError
from ..filepath_utils import clean_filepath
from ..metadata import AlbumMetadata
from ..metadata.util import get_album_track_ids
from .artwork import download_artwork, relocate_artwork_tempdirs
from .media import Media, Pending
from .track import PendingTrack

logger = logging.getLogger("streamrip")


@dataclass(slots=True)
class Album(Media):
    meta: AlbumMetadata
    tracks: list[PendingTrack]
    config: Config
    # folder where the tracks will be downloaded
    folder: str
    db: Database
    # Tidal only reveals the sampling rate of a hi-res release in a track's
    # playback manifest, which arrives after this folder has been named. The
    # first track to report one records it here so postprocess can correct
    # the metadata and the folder name.
    observed_sampling_rate: float | None = None

    async def preprocess(self):
        progress.add_title(self.meta.album)

    async def download(self):
        async def _resolve_and_download(pending: Pending):
            try:
                track = await pending.resolve()
                if track is None:
                    return
                if self.observed_sampling_rate is None:
                    rate = getattr(track.downloadable, "sampling_rate", None)
                    if rate:
                        self.observed_sampling_rate = rate
                await track.rip()
            except Exception as e:
                logger.error(f"Error downloading track: {e}")
                # Record it. PendingTrack.resolve() logs the failures it
                # handles itself, but anything else -- a 502 from the API, a
                # transport error, a JSON decode failure -- propagates to here,
                # where it used to be logged and dropped. That left no trace
                # anywhere: no file, no downloads.db row, and nothing for
                # `rip repair` to retry.
                item_id = getattr(pending, "id", None)
                client = getattr(pending, "client", None)
                if item_id is not None and client is not None:
                    self.db.set_failed(client.source, "track", str(item_id))

        results = await asyncio.gather(
            *[_resolve_and_download(p) for p in self.tracks], return_exceptions=True
        )

        for result in results:
            if isinstance(result, Exception):
                logger.error(f"Album track processing error: {result}")

    async def postprocess(self):
        self._apply_observed_sampling_rate()
        progress.remove_title(self.meta.album)

    def _apply_observed_sampling_rate(self):
        """Correct a folder named before the real sampling rate was known.

        Runs after every track has finished, so nothing is still writing into
        the directory being renamed.
        """
        rate = self.observed_sampling_rate
        if rate is None or self.meta.info.sampling_rate is not None:
            return

        # 48000/1000 gives 48.0, which would render as "48.0kHz" where Qobuz
        # gives "48kHz". Keep whole numbers whole.
        self.meta.info.sampling_rate = int(rate) if float(rate).is_integer() else rate

        c = self.config.session
        new_name = clean_filepath(
            self.meta.format_folder_path(c.filepaths.folder_format),
            c.filepaths.restrict_characters,
        )

        # folder_format may contain separators -- the default is
        # "{albumartist}/{title} ...", so format_folder_path() returns a
        # *relative path*, not a leaf name. Strip as many components off
        # self.folder as the formatter contributes, or the artist directory
        # gets repeated: .../ghostbells/ghostbells/Album.
        base = self.folder
        for _ in range(len(PurePath(new_name).parts)):
            base = os.path.dirname(base)

        new_folder = os.path.join(base, new_name)
        if new_folder == self.folder:
            return

        if not os.path.isdir(base):
            # The reconstruction is wrong if this does not exist; renaming
            # would fail with a confusing ENOENT naming the source rather than
            # the real problem.
            logger.warning(
                "Not renaming %s: computed base %s does not exist",
                self.folder,
                base,
            )
            return

        if os.path.exists(new_folder):
            # Something is already there -- merging directories is not this
            # function's job, so leave the name alone and say why.
            logger.warning(
                "Not renaming %s to %s: destination already exists",
                self.folder,
                new_folder,
            )
            return

        try:
            os.rename(self.folder, new_folder)
            logger.debug("Renamed %s -> %s", self.folder, new_folder)
            relocate_artwork_tempdirs(self.folder, new_folder)
            self.folder = new_folder
        except OSError as e:
            logger.warning("Could not rename %s: %s", self.folder, e)


@dataclass(slots=True)
class PendingAlbum(Pending):
    id: str
    client: Client
    config: Config
    db: Database

    async def resolve(self) -> Album | None:
        try:
            resp = await self.client.get_metadata(self.id, "album")
        except NonStreamableError as e:
            logger.error(
                f"Album {self.id} not available to stream on {self.client.source} ({e})",
            )
            return None

        try:
            meta = AlbumMetadata.from_album_resp(resp, self.client.source)
        except Exception as e:
            logger.error(f"Error building album metadata for {id=}: {e}")
            return None

        if meta is None:
            logger.error(
                f"Album {self.id} not available to stream on {self.client.source}",
            )
            return None

        tracklist = get_album_track_ids(self.client.source, resp)
        folder = self.config.session.downloads.folder
        album_folder = self._album_folder(folder, meta)
        os.makedirs(album_folder, exist_ok=True)
        embed_cover, _ = await download_artwork(
            self.client.session,
            album_folder,
            meta.covers,
            self.config.session.artwork,
            for_playlist=False,
        )
        pending_tracks = [
            PendingTrack(
                id,
                album=meta,
                client=self.client,
                config=self.config,
                folder=album_folder,
                db=self.db,
                cover_path=embed_cover,
            )
            for id in tracklist
        ]
        logger.debug("Pending tracks: %s", pending_tracks)
        return Album(meta, pending_tracks, self.config, album_folder, self.db)

    def _album_folder(self, parent: str, meta: AlbumMetadata) -> str:
        config = self.config.session
        if config.downloads.source_subdirectories:
            parent = os.path.join(parent, self.client.source.capitalize())
        formatter = config.filepaths.folder_format
        folder = clean_filepath(
            meta.format_folder_path(formatter), config.filepaths.restrict_characters
        )

        return os.path.join(parent, folder)
