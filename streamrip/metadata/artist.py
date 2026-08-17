from __future__ import annotations

import logging
from dataclasses import dataclass, field

logger = logging.getLogger("streamrip")


@dataclass(slots=True)
class AlbumSummary:
    """Enough about an album to decide whether you want it.

    Taken from the artist response, which already carries the full album
    objects, so listing a discography costs no extra requests.
    """

    id: str
    title: str
    year: str
    tracks: int
    quality: str


@dataclass(slots=True)
class ArtistMetadata:
    name: str
    ids: list[str]
    summaries: list[AlbumSummary] = field(default_factory=list)

    def album_ids(self):
        return self.ids

    @classmethod
    def from_resp(cls, resp: dict, source: str) -> ArtistMetadata:
        logger.debug(resp)
        if source == "qobuz":
            albums = resp["albums"]["items"]
        elif source in ("tidal", "deezer"):
            albums = resp["albums"]
        else:
            raise NotImplementedError

        ids = [str(a["id"]) for a in albums]
        return cls(resp["name"], ids, [_summarise(a, source) for a in albums])


def _summarise(a: dict, source: str) -> AlbumSummary:
    if source == "qobuz":
        date = a.get("release_date_original") or a.get("release_date") or ""
        tracks = a.get("tracks_count") or 0
        depth, rate = a.get("maximum_bit_depth"), a.get("maximum_sampling_rate")
        quality = f"{depth}bit/{rate}kHz" if depth and rate else ""
    elif source == "tidal":
        date = a.get("releaseDate") or ""
        tracks = a.get("numberOfTracks") or 0
        tags = (a.get("mediaMetadata") or {}).get("tags") or []
        quality = "hi-res" if "HIRES_LOSSLESS" in tags else "lossless" if tags else ""
    else:  # deezer
        date = a.get("release_date") or ""
        tracks = a.get("nb_tracks") or 0
        quality = ""

    return AlbumSummary(
        id=str(a["id"]),
        title=str(a.get("title") or "Unknown"),
        year=str(date)[:4],
        tracks=int(tracks),
        quality=quality,
    )
