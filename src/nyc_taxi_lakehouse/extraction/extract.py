import httpx

from nyc_taxi_lakehouse.storage.s3 import S3Client


def extract_to_s3(source_url: str, bucket: str, key: str, s3_client: S3Client) -> None:

    with httpx.Client(
        timeout=httpx.Timeout(timeout=120,connect=30,read=120),
        follow_redirects=True
    ) as http_client:
        with http_client.stream("GET", source_url) as response:
            response.raise_for_status()

            s3_client.upload_stream(
                chunks=response.iter_bytes(chunk_size=64 * 1024),
                bucket=bucket,
                key=key,
            )