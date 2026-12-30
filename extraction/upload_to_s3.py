import boto3
import os

from pathlib import Path
from botocore.exceptions import ClientError


# -----------------------------------------
# STEP 1: CONFIGURATION
# -----------------------------------------

BUCKET_NAME = "spotify-data-engineering-project-1"

REGION = "ap-southeast-2"

LOCAL_FILE = Path(__file__).parent / "data" / "dataset.csv"

S3_KEY = "raw/spotify_tracks/dataset.csv"


# -----------------------------------------
# STEP 2: CREATE S3 CLIENT
# -----------------------------------------

s3_client = boto3.client(
    "s3",
    region_name=REGION
)


# -----------------------------------------
# STEP 3: VALIDATE LOCAL FILE
# -----------------------------------------

def validate_file():

    if not LOCAL_FILE.exists():

        raise FileNotFoundError(
            f"Dataset not found: {LOCAL_FILE}"
        )

    file_size = LOCAL_FILE.stat().st_size

    print("Dataset found successfully")

    print(f"File size: {file_size / (1024 * 1024):.2f} MB")


# -----------------------------------------
# STEP 4: CHECK S3 BUCKET
# -----------------------------------------

def check_bucket():

    try:

        s3_client.head_bucket(
            Bucket=BUCKET_NAME
        )

        print("S3 bucket is accessible")

    except ClientError as error:

        raise Exception(
            f"Unable to access S3 bucket: {error}"
        )


# -----------------------------------------
# STEP 5: UPLOAD DATASET
# -----------------------------------------

def upload_to_s3():

    try:

        print("\nUploading dataset to S3...")

        s3_client.upload_file(

            str(LOCAL_FILE),

            BUCKET_NAME,

            S3_KEY

        )

        print("\nUpload successful!")

        print(
            f"S3 Location: s3://{BUCKET_NAME}/{S3_KEY}"
        )

    except ClientError as error:

        print(f"Upload failed: {error}")

        raise


# -----------------------------------------
# STEP 6: VERIFY UPLOADED FILE
# -----------------------------------------

def verify_upload():

    response = s3_client.head_object(

        Bucket=BUCKET_NAME,

        Key=S3_KEY

    )

    print("\nUpload verification successful")

    print(
        "Uploaded file size:",
        response["ContentLength"],
        "bytes"
    )


# -----------------------------------------
# STEP 7: MAIN EXECUTION
# -----------------------------------------

if __name__ == "__main__":

    print("Spotify Data Pipeline Started")

    validate_file()

    check_bucket()

    upload_to_s3()

    verify_upload()

    print("\nPipeline completed successfully!")