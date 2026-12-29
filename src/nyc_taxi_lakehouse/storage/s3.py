from collections.abc import Iterable

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError


class S3Client:
    def __init__(
        self,
        endpoint_url: str,
        region_name: str,
    ) -> None:
        self.client = boto3.client(
            "s3",
            endpoint_url=endpoint_url,
            region_name=region_name,
            config=Config(
                signature_version="s3v4",
                s3={"addressing_style": "path"},
            ),
        )

    def object_exists(self, bucket: str, key: str) -> bool:
        try:
            self.client.head_object(Bucket=bucket, Key=key)
            return True
        except ClientError as error:
            if error.response["ResponseMetadata"]["HTTPStatusCode"] == 404:
                return False

            raise

    def upload_stream(
        self,
        chunks: Iterable[bytes],
        bucket: str,
        key: str,
        part_size: int = 16 * 1024 * 1024,
    ) -> None:

        multipart = self.client.create_multipart_upload(
            Bucket=bucket,
            Key=key,
        )
        upload_id = multipart["UploadId"]
        parts = []
        part_number = 1
        buffer = bytearray()

        try:
            for chunk in chunks:
                buffer.extend(chunk)

                while len(buffer) >= part_size:
                    part = bytes(buffer[:part_size])
                    del buffer[:part_size]

                    response = self.client.upload_part(
                        Bucket=bucket,
                        Key=key,
                        UploadId=upload_id,
                        PartNumber=part_number,
                        Body=part,
                    )

                    parts.append(
                        {
                            "PartNumber": part_number,
                            "ETag": response["ETag"],
                        }
                    )
                    part_number += 1

            # Upload final part
            if buffer:
                response = self.client.upload_part(
                    Bucket=bucket,
                    Key=key,
                    UploadId=upload_id,
                    PartNumber=part_number,
                    Body=bytes(buffer),
                )

                parts.append(
                    {
                        "PartNumber": part_number,
                        "ETag": response["ETag"],
                    }
                )

            self.client.complete_multipart_upload(
                Bucket=bucket,
                Key=key,
                UploadId=upload_id,
                MultipartUpload={"Parts": parts},
            )

        except Exception:
            try:
                self.client.abort_multipart_upload(
                    Bucket=bucket,
                    Key=key,
                    UploadId=upload_id,
                )
            except Exception:
                pass

            raise