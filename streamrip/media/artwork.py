import asyncio
import logging
import os
import shutil

import aiohttp
from PIL import Image

from ..client import BasicDownloadable
from ..config import ArtworkConfig
from ..metadata import Covers

_artwork_tempdirs: set[str] = set()

logger = logging.getLogger("streamrip")

# Artwork requests are not rate limited the way API and track requests are, and
# an artist resolve gathers *every* album at once (see Artist._resolve_then_
# download) -- two image requests each. For a large discography that is well
# over a hundred simultaneous connections to one image host, which times out
# rather than downloading faster. Bound it here so every caller benefits.
_MAX_CONCURRENT_ARTWORK = 8
_ARTWORK_ATTEMPTS = 3

_artwork_semaphores: dict[asyncio.AbstractEventLoop, asyncio.Semaphore] = {}


def _artwork_semaphore() -> asyncio.Semaphore:
    """One semaphore per running loop; a module-level one binds to the wrong loop."""
    loop = asyncio.get_running_loop()
    sem = _artwork_semaphores.get(loop)
    if sem is None:
        sem = asyncio.Semaphore(_MAX_CONCURRENT_ARTWORK)
        _artwork_semaphores[loop] = sem
    return sem


async def _fetch_artwork(session, url: str, path: str) -> None:
    """Download one image, retrying the timeouts that come from overload.

    A failure here used to mean an album silently ending up with no cover at
    all, so it is worth a couple of retries before giving up.
    """
    last: Exception | None = None
    for attempt in range(1, _ARTWORK_ATTEMPTS + 1):
        try:
            async with _artwork_semaphore():
                await BasicDownloadable(session, url, "jpg").download(
                    path, lambda _: None
                )
            return
        except (aiohttp.ClientError, asyncio.TimeoutError, OSError) as e:
            last = e
            if attempt < _ARTWORK_ATTEMPTS:
                await asyncio.sleep(2 ** (attempt - 1))
                logger.debug(
                    "Artwork attempt %d/%d failed for %s: %s",
                    attempt,
                    _ARTWORK_ATTEMPTS,
                    url,
                    e,
                )
    assert last is not None
    raise last


def remove_artwork_tempdirs():
    logger.debug("Removing dirs %s", _artwork_tempdirs)
    for path in _artwork_tempdirs:
        try:
            shutil.rmtree(path)
        except FileNotFoundError:
            # A recorded temp dir that has vanished usually means its folder
            # was moved, leaving the real one stranded somewhere else -- say
            # so rather than passing silently, which is how that went unseen.
            logger.warning("Artwork temp dir %s was not found for cleanup", path)
    _artwork_tempdirs.clear()


def relocate_artwork_tempdirs(old_root: str, new_root: str) -> None:
    """Point cleanup at temp dirs whose album folder has since been renamed.

    The __artwork path is recorded when the cover is downloaded, and the album
    folder can be renamed afterwards (Album._apply_observed_sampling_rate).
    Without this, cleanup tries the old path and __artwork is left behind in
    the renamed folder.
    """
    prefix = old_root.rstrip(os.sep) + os.sep
    for path in list(_artwork_tempdirs):
        if path.startswith(prefix):
            _artwork_tempdirs.discard(path)
            _artwork_tempdirs.add(os.path.join(new_root, path[len(prefix):]))


async def download_artwork(
    session: aiohttp.ClientSession,
    folder: str,
    covers: Covers,
    config: ArtworkConfig,
    for_playlist: bool,
) -> tuple[str | None, str | None]:
    """Download artwork and update passed Covers object with filepaths.

    If paths for the selected sizes already exist in `covers`, nothing will
    be downloaded.

    If `for_playlist` is set, it will not download hires cover art regardless
    of the config setting.

    Embedded artworks are put in a temporary directory under `folder` called
    "__embed" that can be deleted once a playlist or album is done downloading.

    Hi-res (saved) artworks are kept in `folder` as "cover.jpg".

    Args:
    ----
        session (aiohttp.ClientSession):
        folder (str):
        covers (Covers):
        config (ArtworkConfig):
        for_playlist (bool): Set to disable saved hires covers.

    Returns:
    -------
        (path to embedded artwork, path to hires artwork)
    """
    save_artwork, embed = config.save_artwork, config.embed
    if for_playlist:
        save_artwork = False

    if not (save_artwork or embed) or covers.empty():
        # No need to download anything
        return None, None

    downloadables = []

    _, l_url, saved_cover_path = covers.largest()
    if saved_cover_path is None and save_artwork:
        saved_cover_path = os.path.join(folder, "cover.jpg")
        assert l_url is not None
        downloadables.append(_fetch_artwork(session, l_url, saved_cover_path))

    _, embed_url, embed_cover_path = covers.get_size(config.embed_size)
    if embed_cover_path is None and embed:
        assert embed_url is not None
        embed_dir = os.path.join(folder, "__artwork")
        os.makedirs(embed_dir, exist_ok=True)
        _artwork_tempdirs.add(embed_dir)
        embed_cover_path = os.path.join(embed_dir, f"cover{hash(embed_url)}.jpg")
        downloadables.append(_fetch_artwork(session, embed_url, embed_cover_path))

    if len(downloadables) == 0:
        return embed_cover_path, saved_cover_path

    try:
        await asyncio.gather(*downloadables)
    except Exception as e:
        # Say which album lost its cover -- the URL alone does not identify it,
        # and the album still downloads, so this is easy to miss entirely.
        logger.error(
            "No cover art for %s after %d attempts: %s",
            os.path.basename(folder) or folder,
            _ARTWORK_ATTEMPTS,
            e,
        )
        return None, None

    # Update `covers` to reflect the current download state
    if save_artwork:
        assert saved_cover_path is not None
        covers.set_largest_path(saved_cover_path)
        if config.saved_max_width > 0:
            downscale_image(saved_cover_path, config.saved_max_width)

    if embed:
        assert embed_cover_path is not None
        covers.set_path(config.embed_size, embed_cover_path)
        if config.embed_max_width > 0:
            downscale_image(embed_cover_path, config.embed_max_width)

    return embed_cover_path, saved_cover_path


def downscale_image(input_image_path: str, max_dimension: int):
    """Downscale an image in place given a maximum allowed dimension.

    Args:
    ----
        input_image_path (str): Path to image
        max_dimension (int): Maximum dimension allowed

    Returns:
    -------


    """
    # Open the image
    image = Image.open(input_image_path)

    # Get the original width and height
    width, height = image.size

    if max_dimension >= max(width, height):
        return

    # Calculate the new dimensions while maintaining the aspect ratio
    if width > height:
        new_width = max_dimension
        new_height = int(height * (max_dimension / width))
    else:
        new_height = max_dimension
        new_width = int(width * (max_dimension / height))

    # Resize the image with the new dimensions
    resized_image = image.resize((new_width, new_height))

    # Save the resized image
    resized_image.save(input_image_path)
