import os

REDIS_HOST = os.getenv("REDIS_HOST", "redis-service")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
STREAM_NAME = os.getenv("STREAM_NAME", "finops:documents:stream")
DLQ_STREAM = os.getenv("DLQ_STREAM", "finops:documents:dlq")
LIVE_LOG_KEY = os.getenv("LIVE_LOG_KEY", "finops:live:logs")
CONSUMER_GROUP = os.getenv("CONSUMER_GROUP", "finops-workers-group")

S3_ENDPOINT = os.getenv("S3_ENDPOINT", "http://seaweedfs-s3:8333")
S3_BUCKET = os.getenv("S3_BUCKET", "finops-lakehouse")
AWS_ACCESS_KEY_ID = os.getenv("AWS_ACCESS_KEY_ID", "any")
AWS_SECRET_ACCESS_KEY = os.getenv("AWS_SECRET_ACCESS_KEY", "any")

GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "")
RATE_LIMIT_PER_SEC = int(os.getenv("RATE_LIMIT_PER_SEC", "16"))
