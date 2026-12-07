import os
import urllib.parse
import urllib.request

import boto3

s3 = boto3.client("s3")
ssm = boto3.client("ssm")

HOST = os.environ["DATABRICKS_HOST"]
VOLUME_DIR = os.environ["VOLUME_DIR"]
TOKEN_PARAM = os.environ["TOKEN_PARAM"]


def lambda_handler(event, context):
    token = ssm.get_parameter(Name=TOKEN_PARAM, WithDecryption=True)["Parameter"]["Value"]
    results = []

    for record in event["Records"]:
        bucket = record["s3"]["bucket"]["name"]
        key = urllib.parse.unquote_plus(record["s3"]["object"]["key"])
        body = s3.get_object(Bucket=bucket, Key=key)["Body"].read()

        path = f"{VOLUME_DIR}/{key.split('/')[-1]}"
        url = f"{HOST}/api/2.0/fs/files{urllib.parse.quote(path)}?overwrite=true"
        req = urllib.request.Request(
            url,
            data=body,
            method="PUT",
            headers={
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/octet-stream",
            },
        )
        with urllib.request.urlopen(req, timeout=120) as resp:
            status = resp.status

        results.append({"file": path, "bytes": len(body), "status": status})

    return results
