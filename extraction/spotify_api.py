import json
import time
import base64
import urllib.parse
import urllib.request
import urllib.error
import ssl
import certifi


class SpotifyAPI:

    # API URLs
    BASE_URL = "https://api.spotify.com/v1"
    TOKEN_URL = "https://accounts.spotify.com/api/token"

    # ---------------------------------------
    # INITIALIZATION
    # ---------------------------------------

    def __init__(self, client_id, client_secret):

        self.client_id = client_id
        self.client_secret = client_secret

        self.access_token = None
        self.token_expiry = 0

        # SSL certificate configuration
        self.ssl_context = ssl.create_default_context(
            cafile=certifi.where()
        )

    # ---------------------------------------
    # STEP 1: GENERATE ACCESS TOKEN
    # ---------------------------------------

    def get_access_token(self):

        # Reuse existing token if still valid
        if (
            self.access_token
            and time.time() < self.token_expiry
        ):
            return self.access_token

        credentials = (
            f"{self.client_id}:{self.client_secret}"
        )

        encoded_credentials = base64.b64encode(
            credentials.encode()
        ).decode()

        headers = {
            "Authorization": f"Basic {encoded_credentials}",
            "Content-Type": "application/x-www-form-urlencoded"
        }

        data = urllib.parse.urlencode({
            "grant_type": "client_credentials"
        }).encode()

        request = urllib.request.Request(
            self.TOKEN_URL,
            data=data,
            headers=headers,
            method="POST"
        )

        try:

            with urllib.request.urlopen(
                request,
                timeout=30,
                context=self.ssl_context
            ) as response:

                result = json.loads(
                    response.read().decode()
                )

            self.access_token = result["access_token"]

            self.token_expiry = (
                time.time()
                + result.get("expires_in", 3600)
                - 60
            )

            print("Spotify authentication successful!")

            return self.access_token

        except urllib.error.HTTPError as error:

            error_body = error.read().decode(
                errors="replace"
            )

            raise Exception(
                f"Spotify authentication failed: "
                f"{error.code} - {error_body}"
            )

    # ---------------------------------------
    # STEP 2: MAKE API REQUEST
    # ---------------------------------------

    def make_request(self, endpoint, params=None):

        if params is None:
            params = {}

        for attempt in range(3):

            token = self.get_access_token()

            query_string = urllib.parse.urlencode(
                params
            )

            url = f"{self.BASE_URL}/{endpoint}"

            if query_string:
                url = f"{url}?{query_string}"

            headers = {
                "Authorization": f"Bearer {token}"
            }

            request = urllib.request.Request(
                url,
                headers=headers,
                method="GET"
            )

            try:

                with urllib.request.urlopen(
                    request,
                    timeout=30,
                    context=self.ssl_context
                ) as response:

                    return json.loads(
                        response.read().decode()
                    )

            except urllib.error.HTTPError as error:

                # Authentication error
                if error.code == 401:

                    self.access_token = None
                    self.token_expiry = 0

                    if attempt < 2:
                        continue

                # Rate limit error
                elif error.code == 429:

                    retry_after = int(
                        error.headers.get(
                            "Retry-After", 5
                        )
                    )

                    print(
                        f"Rate limited. Waiting {retry_after} seconds."
                    )

                    time.sleep(
                        min(retry_after, 30)
                    )

                    continue

                # Server error
                elif error.code >= 500:

                    time.sleep(2 ** attempt)

                    continue

                error_body = error.read().decode(
                    errors="replace"
                )

                raise Exception(
                    f"Spotify API error: "
                    f"{error.code} - {error_body}"
                )

        raise Exception(
            "Spotify API request failed after retries"
        )

    # ---------------------------------------
    # STEP 3: SEARCH TRACKS
    # ---------------------------------------

    def search_tracks(
        self,
        search_query,
        market="IN",
        limit=50,
        max_pages=2
    ):

        tracks_data = []

        offset = 0

        for page in range(max_pages):

            params = {

                "q": search_query,

                "type": "track",

                "market": market,

                "limit": limit,

                "offset": offset

            }

            response = self.make_request(
                "search",
                params
            )

            tracks = response.get(
                "tracks", {}
            ).get("items", [])

            if not tracks:
                break

            for track in tracks:

                artists = track.get(
                    "artists", []
                )

                album = track.get(
                    "album", {}
                )

                artist_ids = [
                    artist.get("id")
                    for artist in artists
                ]

                artist_names = [
                    artist.get("name")
                    for artist in artists
                ]

                record = {

                    "track_id": track.get("id"),

                    "track_name": track.get("name"),

                    "artist_ids": artist_ids,

                    "artist_names": artist_names,

                    "album_id": album.get("id"),

                    "album_name": album.get("name"),

                    "release_date": album.get(
                        "release_date"
                    ),

                    "popularity": track.get(
                        "popularity"
                    ),

                    "duration_ms": track.get(
                        "duration_ms"
                    ),

                    "explicit": track.get(
                        "explicit"
                    ),

                    "track_number": track.get(
                        "track_number"
                    ),

                    "disc_number": track.get(
                        "disc_number"
                    ),

                    "spotify_url": track.get(
                        "external_urls", {}
                    ).get("spotify")

                }

                tracks_data.append(record)

            if len(tracks) < limit:
                break

            offset += limit

        return tracks_data