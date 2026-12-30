import json
import os
import boto3

from datetime import datetime, timezone

from spotify_api import SpotifyAPI


# -----------------------------------
# AWS CLIENTS
# -----------------------------------

s3 = boto3.client("s3")

secrets_manager = boto3.client(
    "secretsmanager"
)


# -----------------------------------
# STEP 1: GET SPOTIFY CREDENTIALS
# -----------------------------------

def get_spotify_credentials():

    secret_arn = os.environ.get(
        "SPOTIFY_SECRET_ARN"
    )

    if secret_arn:

        response = secrets_manager.get_secret_value(
            SecretId=secret_arn
        )

        credentials = json.loads(
            response["SecretString"]
        )

        return (
            credentials["CLIENT_ID"],
            credentials["CLIENT_SECRET"]
        )

    # Local testing only.
    # Do not hardcode credentials.

    client_id = os.environ.get(
        "SPOTIFY_CLIENT_ID"
    )

    client_secret = os.environ.get(
        "SPOTIFY_CLIENT_SECRET"
    )

    if not client_id or not client_secret:

        raise ValueError(
            "Spotify credentials are missing"
        )

    return client_id, client_secret


# -----------------------------------
# STEP 2: EXTRACT SPOTIFY DATA
# -----------------------------------

def extract_spotify_data():

    client_id, client_secret = (
        get_spotify_credentials()
    )

    spotify = SpotifyAPI(
        client_id,
        client_secret
    )

    search_terms = os.environ.get(
        "SEARCH_TERMS",
        "Arijit Singh,Ed Sheeran,Coldplay"
    ).split(",")

    market = os.environ.get(
        "SPOTIFY_MARKET",
        "IN"
    )

    max_pages = int(
        os.environ.get(
            "MAX_PAGES_PER_TERM",
            "2"
        )
    )

    all_tracks = {}

    for term in search_terms:

        term = term.strip()

        if not term:
            continue

        print(
            f"Extracting Spotify data for: {term}"
        )

        tracks = spotify.search_tracks(
            search_query=term,
            market=market,
            limit=50,
            max_pages=max_pages
        )

        for track in tracks:

            track_id = track.get("track_id")

            if track_id:
                all_tracks[track_id] = track

    return list(all_tracks.values())


# -----------------------------------
# STEP 3: UPLOAD DATA INTO S3
# -----------------------------------

def upload_to_s3(data):

    bucket_name = os.environ["S3_BUCKET"]

    prefix = os.environ.get(
        "S3_PREFIX",
        "raw/tracks"
    )

    current_time = datetime.now(
        timezone.utc
    )

    ingestion_date = current_time.strftime(
        "%Y-%m-%d"
    )

    file_timestamp = current_time.strftime(
        "%Y%m%d_%H%M%S"
    )

    s3_key = (
        f"{prefix}/"
        f"ingestion_date={ingestion_date}/"
        f"spotify_tracks_{file_timestamp}.json"
    )

    json_data = json.dumps(
        data,
        indent=4
    )

    s3.put_object(

        Bucket=bucket_name,

        Key=s3_key,

        Body=json_data.encode("utf-8"),

        ContentType="application/json"

    )

    print(
        f"Successfully uploaded {len(data)} records"
    )

    print(
        f"S3 location: s3://{bucket_name}/{s3_key}"
    )

    return s3_key


# -----------------------------------
# STEP 4: LAMBDA HANDLER
# -----------------------------------

def lambda_handler(event, context):

    try:

        print("Spotify extraction started")

        # Extract Spotify records

        spotify_data = extract_spotify_data()

        if not spotify_data:

            print("No Spotify records found")

            return {
                "statusCode": 200,
                "body": json.dumps({
                    "message": "No records found",
                    "record_count": 0
                })
            }

        # Upload extracted data into S3

        s3_key = upload_to_s3(
            spotify_data
        )

        print("Spotify extraction completed")

        return {

            "statusCode": 200,

            "body": json.dumps({

                "message": "Spotify extraction successful",

                "record_count": len(spotify_data),

                "s3_location": s3_key

            })

        }

    except Exception as error:

        print(
            f"Spotify pipeline failed: {str(error)}"
        )

        raise