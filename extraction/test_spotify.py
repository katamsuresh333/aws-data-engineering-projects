import os
import json

from spotify_api import SpotifyAPI


# ---------------------------------------
# STEP 1: GET SPOTIFY CREDENTIALS
# ---------------------------------------

CLIENT_ID = os.environ.get(
    "SPOTIFY_CLIENT_ID"
)

CLIENT_SECRET = os.environ.get(
    "SPOTIFY_CLIENT_SECRET"
)


# ---------------------------------------
# STEP 2: VALIDATE CREDENTIALS
# ---------------------------------------

if not CLIENT_ID or not CLIENT_SECRET:

    raise ValueError(
        "Spotify credentials are missing"
    )


# ---------------------------------------
# STEP 3: CREATE SPOTIFY OBJECT
# ---------------------------------------

spotify = SpotifyAPI(
    CLIENT_ID,
    CLIENT_SECRET
)


# ---------------------------------------
# STEP 4: TEST AUTHENTICATION
# ---------------------------------------

print("\nTesting Spotify authentication...\n")

token = spotify.get_access_token()


# ---------------------------------------
# STEP 5: EXTRACT TRACK DATA
# ---------------------------------------

print("\nExtracting Spotify tracks...\n")

tracks = spotify.search_tracks(

    search_query="Arijit Singh",

    market="IN",

    limit=10,

    max_pages=1

)


# ---------------------------------------
# STEP 6: DISPLAY RECORD COUNT
# ---------------------------------------

print("\nTotal records extracted:", len(tracks))


# ---------------------------------------
# STEP 7: DISPLAY DATA
# ---------------------------------------

print("\nSpotify Track Data:\n")

print(
    json.dumps(
        tracks,
        indent=4,
        ensure_ascii=False
    )
)


# ---------------------------------------
# STEP 8: SAVE JSON FILE
# ---------------------------------------

with open(
    "spotify_tracks.json",
    "w",
    encoding="utf-8"
) as file:

    json.dump(
        tracks,
        file,
        indent=4,
        ensure_ascii=False
    )


print("\nSpotify data saved successfully!")

print("File name: spotify_tracks.json")