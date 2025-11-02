
from __future__ import annotations
import re
import uuid
from typing import Optional

class SqsError(RuntimeError):
    pass

def parse_region_from_queue_url(queue_url: str) -> Optional[str]:
    m = re.match(r'^https?://sqs\.([a-z0-9-]+)\.amazonaws\.com/.*$', queue_url)
    if m:
        return m.group(1)
    return None

def make_client(queue_url: str, profile: str | None = None):
    try:
        import boto3
        from botocore.exceptions import ClientError  # noqa: F401
    except Exception as e:
        raise SqsError(f"missing_dependency_boto3: {e}")
    region = parse_region_from_queue_url(queue_url)
    # Default profile if not provided
    profile_eff = profile if profile is not None else "default"
    if region:
        session = boto3.Session(profile_name=profile_eff, region_name=region)
    else:
        session = boto3.Session(profile_name=profile_eff)
    return session.client("sqs")

def send_text_message(sqs_client, queue_url: str, group_id: str, body_text: str) -> dict:
    from botocore.exceptions import ClientError
    try:
        resp = sqs_client.send_message(
            QueueUrl=queue_url,
            MessageBody=body_text,
            MessageGroupId=group_id,
            MessageDeduplicationId=str(uuid.uuid4()),
        )
        return {"MessageId": resp.get("MessageId"), "MD5OfMessageBody": resp.get("MD5OfMessageBody")}
    except ClientError as e:
        raise SqsError(f"sqs_send_failed: {e}")
