from aws_cdk import (
    Stack,
    RemovalPolicy,
    CfnOutput,
    aws_lambda as _lambda,
    aws_s3 as s3,
    Duration,
    aws_iam as iam,
    aws_glue as glue,
    aws_s3_assets as s3_assets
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

        # Normalize: PySpark job that turns raw JSON into partitioned Parquet
        normalize_script = s3_assets.Asset(
            self, "NormalizeScript",
            path="../glue_jobs/normalize.py",
        )

        # Assigning the necessary IAM permissions
        glue_role = iam.Role(
            self, "GlueJobRole",
            assumed_by=iam.ServicePrincipal("glue.amazonaws.com"),
            managed_policies=[
                iam.ManagedPolicy.from_aws_managed_policy_name("service-role/AWSGlueServiceRole")
            ],
        )
        self.buckets["raw"].grant_read(glue_role)
        self.buckets["processed"].grant_read_write(glue_role)
        normalize_script.grant_read(glue_role)

        normalize_job = glue.CfnJob(
            self,"NormalizeJob",
            role=glue_role.role_arn,
            glue_version="5.0",
            worker_type="G.1X",
            number_of_workers=2,
            timeout=15,
            max_retries=0,
            command=glue.CfnJob.JobCommandProperty(
                name="glueetl",
                python_version="3",
                script_location=normalize_script.s3_object_url,
            ),
            default_arguments={
                "--RAW_PATH": f"s3://{self.buckets['raw'].bucket_name}",
                "--OUTPUT_PATH": f"s3://{self.buckets['processed'].bucket_name}/ad_performance",
            },
        )

        CfnOutput(self, "NormalizeJobName", value=normalize_job.ref)

        self.buckets['raw'].grant_write(ingest_fn)
        CfnOutput(
            self,
            "IngestFunctionName",
            value=ingest_fn.function_name
        )
