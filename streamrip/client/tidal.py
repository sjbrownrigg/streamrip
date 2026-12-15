import asyncio
import base64
import json
import logging
import re
import time
from json import JSONDecodeError

import aiohttp

from ..config import Config
from ..exceptions import ItemNotFoundError, NonStreamableError
from .client import Client
from .downloadable import TidalDASHDownloadable, TidalDownloadable

logger = logging.getLogger("streamrip")

BASE = "https://api.tidalhifi.com/v1"
AUTH_URL = "https://auth.tidal.com/v1/oauth2"

# Tidal grants different entitlements to different official clients, and no
# single one of these gets everything:
#
#   HIRES    - serves HI_RES_LOSSLESS over an MPEG-DASH manifest (24-bit FLAC),
#              but downgrades plain LOSSLESS releases to AAC 320.
#   LOSSLESS - serves LOSSLESS as FLAC over a BTS manifest (16-bit/44.1kHz),
#              but is never offered hi-res at all.
#
# So a track is fetched with whichever client can actually give it its best
# available quality; see get_downloadable(). Tokens are issued per client, so
# each needs its own login.
HIRES_CLIENT_ID = base64.b64decode("ZlgySnhkbW50WldLMGl4VA==").decode("iso-8859-1")
HIRES_CLIENT_SECRET = base64.b64decode(
    "MU5tNUFmREFqeHJnSkZKYktOV0xlQXlLR1ZHbUlOdVhQUExIVlhBdnhBZz0=",
).decode("iso-8859-1")
LOSSLESS_CLIENT_ID = base64.b64decode("NE4zbjZRMXg5NUxMNUs3cA==").decode("iso-8859-1")
LOSSLESS_CLIENT_SECRET = base64.b64decode(
    "b0tPWGZKVzM3MWNYNnhhWjBQeWhnR05CZE5MbEJaZDRBS0tZb3VnTWppaz0=",
).decode("iso-8859-1")

# The hi-res client stays the default for metadata and for the primary login,
# so existing configs and code paths are unaffected.
CLIENT_ID = HIRES_CLIENT_ID
CLIENT_SECRET = HIRES_CLIENT_SECRET
AUTH = aiohttp.BasicAuth(login=CLIENT_ID, password=CLIENT_SECRET)
LOSSLESS_AUTH = aiohttp.BasicAuth(
    login=LOSSLESS_CLIENT_ID, password=LOSSLESS_CLIENT_SECRET
)
STREAM_URL_REGEX = re.compile(
    r"#EXT-X-STREAM-INF:BANDWIDTH=\d+,AVERAGE-BANDWIDTH=\d+,CODECS=\"(?!jpeg)[^\"]+\",RESOLUTION=\d+x\d+\n(.+)"
)

QUALITY_MAP = {
    0: "LOW",  # AAC
    1: "HIGH",  # AAC
    2: "LOSSLESS",  # CD Quality
    3: "HI_RES",  # MQA
    4: "HI_RES_LOSSLESS",  # 24-bit FLAC, served as an MPEG-DASH manifest
}


class TidalClient(Client):
    """TidalClient."""

    source = "tidal"
    max_quality = 4

    def __init__(self, config: Config):
        self.logged_in = False
        self.global_config = config
        self.config = config.session.tidal
        self.rate_limiter = self.get_rate_limiter(
            config.session.downloads.requests_per_minute,
        )
        # track id -> whether the release has a hi-res master, from metadata
        # we have already fetched. Saves asking the wrong client first.
        self._hires_tags: dict[str, bool] = {}

    async def login(self):
        self.session = await self.get_session(
            verify_ssl=self.global_config.session.downloads.verify_ssl
        )
        c = self.config
        if not c.access_token:
            raise Exception("Access token not found in config.")

        self.token_expiry = float(c.token_expiry)
        self.refresh_token = c.refresh_token

        if self.token_expiry - time.time() < 86400:  # 1 day
            await self._refresh_access_token()
        else:
            await self._login_by_access_token(c.access_token, c.user_id)

        # Refresh the second client's token too, so LOSSLESS-only releases do
        # not quietly start coming back as AAC when it lapses.
        self.lossless_ok = await self.lossless_token_valid()
        if not self.lossless_ok and c.lossless_access_token:
            logger.warning(
                "Tidal lossless token has expired and could not be refreshed. "
                "Releases without a hi-res master will download as AAC until "
                "you run `rip config --tidal` again."
            )

        self.logged_in = True

    async def get_metadata(self, item_id: str, media_type: str) -> dict:
        """Send a request to the api for information.

        :param item_id:
        :type item_id: str
        :param media_type: track, album, playlist, or video.
        :type media_type: str
        :rtype: dict
        """
        assert media_type in (
            "track",
            "album",
            "playlist",
            "video",
            "artist",
        ), media_type

        url = f"{media_type}s/{item_id}"
        item = await self._api_request(url)
        if media_type in ("playlist", "album"):
            # TODO: move into new method and make concurrent
            resp = await self._api_request(f"{url}/items")
            tracks_left = item["numberOfTracks"]
            if tracks_left > 100:
                offset = 0
                while tracks_left > 0:
                    offset += 100
                    tracks_left -= 100
                    items_resp = await self._api_request(
                        f"{url}/items", {"offset": offset}
                    )
                    resp["items"].extend(items_resp["items"])

            # An album or playlist can list music videos alongside its tracks
            # (an iTunes-era deluxe edition, say: 23 tracks, 25 items). A video
            # has its own id space and 404s on /tracks/<id>, so treating it as
            # a track logged an error and a "failed download" for something
            # that was never an audio track -- one `rip repair` could not fix.
            item["tracks"] = [
                entry["item"]
                for entry in resp["items"]
                if entry.get("type", "track") != "video"
            ]
            skipped = len(resp["items"]) - len(item["tracks"])
            if skipped:
                logger.debug(
                    "TIDAL: skipping %d video item(s) in %s %s", skipped, media_type, item_id
                )
        elif media_type == "artist":
            logger.debug("filtering eps")
            album_resp, ep_resp = await asyncio.gather(
                self._api_request(f"{url}/albums"),
                self._api_request(f"{url}/albums", params={"filter": "EPSANDSINGLES"}),
            )

            item["albums"] = album_resp["items"]
            item["albums"].extend(ep_resp["items"])
        elif media_type == "track":
            # The response already says whether a hi-res master exists, and
            # get_downloadable is called moments later. Remember it so that
            # call can ask the right client first instead of asking the wrong
            # one and retrying -- that retry was a second API request for
            # every track without a hi-res master, which is most of them.
            tags = (item.get("mediaMetadata") or {}).get("tags") or []
            self._hires_tags[str(item_id)] = "HIRES_LOSSLESS" in tags

            try:
                resp = await self._api_request(
                    f"tracks/{item_id!s}/lyrics", base="https://tidal.com/v1"
                )

                # Use unsynced lyrics for MP3, synced for others (FLAC, OPUS, etc)
                if (
                    self.global_config.session.conversion.enabled
                    and self.global_config.session.conversion.codec.upper() == "MP3"
                ):
                    item["lyrics"] = resp.get("lyrics") or ""
                else:
                    item["lyrics"] = resp.get("subtitles") or resp.get("lyrics") or ""
            except ItemNotFoundError:
                # Most tracks simply have no lyrics. That is the expected
                # answer, not a problem worth reporting.
                logger.debug("No lyrics available for track %s", item_id)
            except (
                NonStreamableError,
                TypeError,
                aiohttp.ClientError,
                asyncio.TimeoutError,
            ) as e:
                # Lyrics that should have been there but could not be
                # fetched -- worth knowing about, never worth the track. Any
                # request failure counts: a 401 from the lyrics endpoint used
                # to escape here and abort the whole download (#959).
                logger.warning(f"Failed to get lyrics for {item_id}: {e}")

        logger.debug(item)
        return item

    async def search(self, media_type: str, query: str, limit: int = 100) -> list[dict]:
        """Search for a query.

        :param query:
        :type query: str
        :param media_type: track, album, playlist, or video.
        :type media_type: str
        :param limit: max is 100
        :type limit: int
        :rtype: dict
        """
        params = {
            "query": query,
            "limit": limit,
        }
        assert media_type in ("album", "track", "playlist", "video", "artist")
        resp = await self._api_request(f"search/{media_type}s", params=params)
        if len(resp["items"]) > 1:
            return [resp]
        return []

    async def get_downloadable(self, track_id: str, quality: int):
        params = {
            "audioquality": QUALITY_MAP[quality],
            "playbackmode": "STREAM",
            "assetpresentation": "FULL",
        }
        lossless_headers = {
            "authorization": f"Bearer {self.config.lossless_access_token}"
        }
        use_lossless_client = (
            getattr(self, "lossless_ok", False)
            and self._hires_tags.get(str(track_id)) is False
        )

        resp = await self._api_request(
            f"tracks/{track_id}/playbackinfopostpaywall",
            params,
            headers=lossless_headers if use_lossless_client else None,
        )
        logger.debug(resp)

        if (
            self._is_lossy(resp)
            and not use_lossless_client
            and getattr(self, "lossless_ok", False)
        ):
            # Only reached when the metadata did not tell us in advance. The
            # hi-res client returns AAC for releases with no hi-res master, so
            # ask the other one before settling for a lossy stream.
            alt = await self._api_request(
                f"tracks/{track_id}/playbackinfopostpaywall",
                params,
                headers=lossless_headers,
            )
            if not self._is_lossy(alt):
                logger.debug(
                    "Track %s is lossy on the hi-res client; using the lossless "
                    "client instead",
                    track_id,
                )
                resp = alt
        try:
            manifest = json.loads(base64.b64decode(resp["manifest"]).decode("utf-8"))
        except KeyError:
            raise Exception(resp["userMessage"])
        except JSONDecodeError:
            # Check if this is a DASH manifest (HI_RES_LOSSLESS uses application/dash+xml)
            mime_type = resp.get("manifestMimeType", "")
            if mime_type == "application/dash+xml":
                return await self._get_downloadable_from_dash(track_id, resp)
            logger.warning(
                f"Failed to get manifest for {track_id}. Retrying with lower quality."
            )
            return await self.get_downloadable(track_id, quality - 1)
        logger.debug(manifest)
        enc_key = manifest.get("keyId")
        if manifest.get("encryptionType") == "NONE":
            enc_key = None
        return TidalDownloadable(
            self.session,
            url=manifest["urls"][0],
            codec=manifest["codecs"],
            encryption_key=enc_key,
            restrictions=manifest.get("restrictions"),
        )

    @staticmethod
    def _is_lossy(resp: dict) -> bool:
        """Whether a playbackinfo response would give us a lossy stream.

        A DASH manifest is always FLAC. A BTS manifest can be either, so the
        codec inside it decides.
        """
        if resp.get("manifestMimeType") == "application/dash+xml":
            return False
        try:
            manifest = json.loads(base64.b64decode(resp["manifest"]).decode("utf-8"))
        except (KeyError, JSONDecodeError, ValueError):
            return False
        return "flac" not in str(manifest.get("codecs", "")).lower()

    async def _get_downloadable_from_dash(self, track_id: str, resp: dict):
        import xml.etree.ElementTree as ET

        dash_xml = base64.b64decode(resp["manifest"]).decode("utf-8")
        logger.debug(f"Parsing DASH manifest for track {track_id}")

        ns = {"mpd": "urn:mpeg:dash:schema:mpd:2011"}
        root = ET.fromstring(dash_xml)

        representation = root.find(".//mpd:Representation", ns)
        if representation is None:
            raise Exception(f"No Representation found in DASH manifest for {track_id}")

        codecs = representation.get("codecs")
        sample_rate = representation.get("audioSamplingRate")
        logger.debug(f"DASH manifest: codecs={codecs}, sampleRate={sample_rate}")

        seg_template = representation.find("mpd:SegmentTemplate", ns)
        if seg_template is None:
            raise Exception(f"No SegmentTemplate in DASH manifest for {track_id}")

        init_url = seg_template.get("initialization")
        media_template = seg_template.get("media")
        start_number = int(seg_template.get("startNumber", "1"))

        if not init_url or not media_template:
            raise Exception(
                f"Missing initialization or media URL in DASH manifest for {track_id}"
            )

        # Parse segment timeline to get total segment count
        timeline = seg_template.find("mpd:SegmentTimeline", ns)
        if timeline is None:
            raise Exception(f"No SegmentTimeline in DASH manifest for {track_id}")

        # Build full segment URL list from the timeline
        segment_numbers = []
        seg_num = start_number
        for s in timeline.findall("mpd:S", ns):
            repeat = int(s.get("r", "0"))
            for _ in range(repeat + 1):
                segment_numbers.append(seg_num)
                seg_num += 1

        segment_urls = [
            media_template.replace("$Number$", str(n)) for n in segment_numbers
        ]

        logger.debug(f"DASH: {len(segment_urls)} segments for track {track_id}")

        return TidalDASHDownloadable(
            self.session,
            init_url=init_url,
            segment_urls=segment_urls,
            codec=codecs,
            encryption_key=None,
            sampling_rate=(int(sample_rate) / 1000 if sample_rate else None),
        )

    async def get_video_file_url(self, video_id: str) -> str:
        """Get the HLS video stream url.

        The stream is downloaded using ffmpeg for now.

        :param video_id:
        :type video_id: str
        :rtype: str
        """
        params = {
            "videoquality": "HIGH",
            "playbackmode": "STREAM",
            "assetpresentation": "FULL",
        }
        resp = await self._api_request(
            f"videos/{video_id}/playbackinfopostpaywall", params=params
        )
        manifest = json.loads(base64.b64decode(resp["manifest"]).decode("utf-8"))
        async with self.session.get(manifest["urls"][0]) as resp:
            available_urls = await resp.json()
        available_urls.encoding = "utf-8"

        # Highest resolution is last
        *_, last_match = STREAM_URL_REGEX.finditer(available_urls.text)

        return last_match.group(1)

    # ---------- Login Utilities ---------------

    async def _login_by_access_token(self, token: str, user_id: str):
        """Login using the access token.

        Used after the initial authorization.

        :param token: access token
        :param user_id: To verify that the user is correct
        """
        headers = {"authorization": f"Bearer {token}"}  # temporary
        async with self.session.get(
            "https://api.tidal.com/v1/sessions",
            headers=headers,
        ) as _resp:
            resp = await _resp.json()

        if resp.get("status", 200) != 200:
            raise Exception(f"Login failed {resp}")

        if str(resp.get("userId")) != str(user_id):
            raise Exception(f"User id mismatch {resp['userId']} v {user_id}")

        c = self.config
        c.user_id = resp["userId"]
        c.country_code = resp["countryCode"]
        c.access_token = token
        self._update_authorization_from_config()

    async def _get_login_link(self) -> str:
        data = {
            "client_id": CLIENT_ID,
            "scope": "r_usr+w_usr+w_sub",
        }
        resp = await self._api_post(f"{AUTH_URL}/device_authorization", data)

        if resp.get("status", 200) != 200:
            raise Exception(f"Device authorization failed {resp}")

        device_code = resp["deviceCode"]
        return f"https://{device_code}"

    def _update_authorization_from_config(self):
        self.session.headers.update(
            {"authorization": f"Bearer {self.config.access_token}"},
        )

    async def _get_auth_status(
        self, device_code, client_id=None, auth=None
    ) -> tuple[int, dict[str, int | str]]:
        """Check if the user has logged in inside the browser.

        returns (status, authentication info)
        """
        data = {
            "client_id": client_id or CLIENT_ID,
            "device_code": device_code,
            "grant_type": "urn:ietf:params:oauth:grant-type:device_code",
            "scope": "r_usr+w_usr+w_sub",
        }
        logger.debug("Checking with %s", data)
        resp = await self._api_post(f"{AUTH_URL}/token", data, auth or AUTH)

        if "status" in resp and resp["status"] != 200:
            if resp["status"] == 400 and resp["sub_status"] == 1002:
                return 2, {}
            else:
                return 1, {}

        ret = {}
        ret["user_id"] = resp["user"]["userId"]
        ret["country_code"] = resp["user"]["countryCode"]
        ret["access_token"] = resp["access_token"]
        ret["refresh_token"] = resp["refresh_token"]
        ret["token_expiry"] = resp["expires_in"] + time.time()
        return 0, ret

    async def _refresh_access_token(self):
        """Refresh the access token given a refresh token.

        The access token expires in a week, so it must be refreshed.
        Requires a refresh token.
        """
        data = {
            "client_id": CLIENT_ID,
            "refresh_token": self.refresh_token,
            "grant_type": "refresh_token",
            "scope": "r_usr+w_usr+w_sub",
        }
        resp = await self._api_post(f"{AUTH_URL}/token", data, AUTH)

        if resp.get("status", 200) != 200:
            raise Exception("Refresh failed")

        c = self.config
        c.access_token = resp["access_token"]
        c.token_expiry = resp["expires_in"] + time.time()
        self._update_authorization_from_config()

    async def lossless_token_valid(self) -> bool:
        """Whether the second client's token can be used, refreshing if needed.

        Returns False when there is no token, or when it has expired and could
        not be refreshed -- in which case LOSSLESS-only releases will come back
        as AAC until the user authorises again.
        """
        c = self.config
        if not c.lossless_access_token:
            return False

        try:
            expiry = float(c.lossless_token_expiry)
        except (TypeError, ValueError):
            expiry = 0.0  # unknown: treat as due for refresh

        if expiry - time.time() > 3600:
            return True

        if not c.lossless_refresh_token:
            return False

        try:
            await self._refresh_lossless_token()
            return True
        except Exception as e:
            logger.warning("Could not refresh the Tidal lossless token: %s", e)
            return False

    async def _refresh_lossless_token(self):
        """Refresh the second client's token, using that client's credentials.

        A refresh token is bound to the client it was issued to, so this cannot
        share _refresh_access_token().
        """
        if not hasattr(self, "session"):
            self.session = await self.get_session()

        data = {
            "client_id": LOSSLESS_CLIENT_ID,
            "refresh_token": self.config.lossless_refresh_token,
            "grant_type": "refresh_token",
            "scope": "r_usr+w_usr+w_sub",
        }
        # The session already carries the primary client's Authorization
        # header by this point, and aiohttp refuses to combine that with an
        # auth= argument, so send Basic credentials as an explicit header that
        # overrides it for this one request.
        basic = base64.b64encode(
            f"{LOSSLESS_CLIENT_ID}:{LOSSLESS_CLIENT_SECRET}".encode()
        ).decode()
        async with self.rate_limiter:
            async with self.session.post(
                f"{AUTH_URL}/token",
                data=data,
                headers={"Authorization": f"Basic {basic}"},
            ) as r:
                resp = await r.json()

        if resp.get("status", 200) != 200:
            raise Exception(f"Lossless token refresh failed: {resp}")

        c = self.config
        c.lossless_access_token = resp["access_token"]
        c.lossless_token_expiry = str(resp["expires_in"] + time.time())

        # Persist it, so a later run reuses the token instead of refreshing
        # again on every invocation.
        try:
            cf = self.global_config.file.tidal
            cf.lossless_access_token = c.lossless_access_token
            cf.lossless_refresh_token = c.lossless_refresh_token
            cf.lossless_token_expiry = c.lossless_token_expiry
            self.global_config.file.set_modified()
        except AttributeError:  # pragma: no cover - config without a file
            pass

        logger.debug("Refreshed the Tidal lossless token")

    async def _get_device_code(self, client_id=None) -> tuple[str, str, int]:
        """Get the device code that will be used to log in on the browser.

        Returns (device_code, verification_uri, seconds_until_expiry). Tidal
        expires the code on its own (~5 minutes), so the caller needs to know
        when to stop polling it and request a fresh one.
        """
        if not hasattr(self, "session"):
            self.session = await self.get_session()

        data = {
            "client_id": client_id or CLIENT_ID,
            "scope": "r_usr+w_usr+w_sub",
        }
        resp = await self._api_post(f"{AUTH_URL}/device_authorization", data)

        if resp.get("status", 200) != 200:
            raise Exception(f"Device authorization failed {resp}")

        return (
            resp["deviceCode"],
            resp["verificationUriComplete"],
            int(resp.get("expiresIn", 300)),
        )

    # ---------- API Request Utilities ---------------

    async def _api_post(self, url, data, auth: aiohttp.BasicAuth | None = None) -> dict:
        """Post to the Tidal API. Status not checked!

        :param url:
        :param data:
        :param auth:
        """
        async with self.rate_limiter:
            async with self.session.post(url, data=data, auth=auth) as resp:
                return await resp.json()

    async def _api_request(
        self, path: str, params=None, base: str = BASE, headers=None
    ) -> dict:
        """Handle Tidal API requests.

        :param path:
        :type path: str
        :param params:
        :param headers: override the session's auth for this request only, used
            to ask as the other Tidal client.
        :rtype: dict
        """
        if params is None:
            params = {}

        params["countryCode"] = self.config.country_code
        params["limit"] = 100

        async with self.rate_limiter:
            async with self.session.get(
                f"{base}/{path}", params=params, headers=headers
            ) as resp:
                if resp.status == 404:
                    # Logged at debug, not warning: some callers ask for
                    # optional things (lyrics) where a 404 is the normal
                    # answer. Callers that do care log it themselves.
                    logger.debug("TIDAL: item not found (404): %s", resp.url)
                    raise ItemNotFoundError(f"TIDAL: item not found: {resp.url}")
                resp.raise_for_status()
                return await resp.json()
