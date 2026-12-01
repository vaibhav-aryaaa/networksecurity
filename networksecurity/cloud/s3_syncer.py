import subprocess

from networksecurity.logging.logger import logging


class S3Sync:
    def sync_folder_to_s3(self, folder: str, aws_bucket_url: str) -> None:
        result = subprocess.run(
            ["aws", "s3", "sync", folder, aws_bucket_url], check=False
        )
        if result.returncode != 0:
            logging.error(
                f"aws s3 sync to {aws_bucket_url} failed with exit code {result.returncode}"
            )

    def sync_folder_from_s3(self, folder: str, aws_bucket_url: str) -> None:
        result = subprocess.run(
            ["aws", "s3", "sync", aws_bucket_url, folder], check=False
        )
        if result.returncode != 0:
            logging.error(
                f"aws s3 sync from {aws_bucket_url} failed with exit code {result.returncode}"
            )
