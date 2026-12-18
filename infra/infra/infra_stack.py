from aws_cdk import (
    Stack,
    RemovalPolicy,
    CfnOutput,
    aws_lambda as _lambda,
    aws_s3 as s3,
    Duration
)
from constructs import Construct

class AdPipelineStack(Stack):

    def __init__(self, scope: Construct, construct_id: str, **kwargs) -> None:
        super().__init__(scope, construct_id, **kwargs)

        # Data lake zones:
        #   raw       - untouched JSON exactly as pulled from each ad platform
        #   processed - cleaned, unified Parquet ready for querying
        #   reports   - validation results and quarantined rows
        bucket_names = ["Raw", "Processed", "Reports"]
        self.buckets = {}

        for name in bucket_names:
            self.buckets[name.lower()] = s3.Bucket(
                self,
                f"{name}Bucket",
                block_public_access=s3.BlockPublicAccess.BLOCK_ALL,
                removal_policy=RemovalPolicy.DESTROY,
                auto_delete_objects=True,
                encryption=s3.BucketEncryption.S3_MANAGED,
                enforce_ssl=True,
            )

            CfnOutput(
                self,
                f"{name}BucketOutput",
                value=self.buckets[name.lower()].bucket_name,
                description=f"Name of the {name} bucket"
            )

        # Ingest: lands raw ad-platform JSON in the raw zone
        ingest_fn = _lambda.Function(
            self,
            "IngestFunction",
            runtime=_lambda.Runtime.PYTHON_3_13,
            handler="handler.handler",
            code=_lambda.Code.from_asset("../lambdas/ingest"),
            timeout=Duration.seconds(60),
            environment={
                "RAW_BUCKET": self.buckets["raw"].bucket_name
            }
        )

        self.buckets['raw'].grant_write(ingest_fn)
        CfnOutput(
            self,
            "IngestFunctionName",
            value=ingest_fn.function_name
        )
