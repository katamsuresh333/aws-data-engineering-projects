from aws_cdk import (
    Stack,
    aws_s3 as s3
)

from constructs import Construct


class CdkInfrastructureStack(Stack):

    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        **kwargs
    ) -> None:

        super().__init__(scope, construct_id, **kwargs)

        # Create Raw S3 Bucket
        s3.Bucket(
            self,
            "RawDataBucket",
            versioned=True
        )

        # Create Silver S3 Bucket
        s3.Bucket(
            self,
            "SilverDataBucket",
            versioned=True
        )

        # Create Gold S3 Bucket
        s3.Bucket(
            self,
            "GoldDataBucket",
            versioned=True
        )