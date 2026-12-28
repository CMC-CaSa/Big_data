"""
HDFS Writer — Consumes cleaned Reddit data from Kafka processed topics
and writes it to HDFS as Parquet files.

Architecture:
    Kafka (reddit.posts.processed / reddit.comments.processed)
        ──▶ HDFS (/data/reddit/posts/... , /data/reddit/comments/...)

Data is buffered in memory and flushed to HDFS as Parquet files in batches.
Files are partitioned by: year / month / day / subreddit.

Delivery: Kafka offsets are committed only after the data is in HDFS, so a crash
never loses a message. The last batch can be written twice: drop duplicates on
`id` when reading.

Directory structure:
    /data/reddit/posts/year=2026/month=02/day=18/subreddit=python/batch_001.parquet
    /data/reddit/comments/year=2026/month=02/day=18/subreddit=python/batch_001.parquet
    /data/reddit/rejected/year=2026/month=02/day=18/post_001.jsonl   (records that do not fit the schema)
"""
import json
import logging
import os
import signal
import sys
import threading
import time
import uuid
from datetime import datetime, timezone
from io import BytesIO

import pyarrow as pa
import pyarrow.parquet as pq
import requests
from hdfs import InsecureClient
from confluent_kafka import Consumer, KafkaError, KafkaException

# ── Logging ─────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("hdfs-writer")

# ── Config ──────────────────────────────────────────────────────────────────
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
CONSUMER_GROUP_ID = os.getenv("CONSUMER_GROUP_ID", "hdfs-writer-group")
INPUT_TOPICS = os.getenv("INPUT_TOPICS", "reddit.posts.processed,reddit.comments.processed,reddit.post-updates.processed").split(",")

HDFS_URL = os.getenv("HDFS_URL", "http://namenode:9870")
HDFS_USER = os.getenv("HDFS_USER", "root")
HDFS_BASE_PATH = os.getenv("HDFS_BASE_PATH", "/data/reddit")

# Buffer settings
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "500"))          # records per batch
FLUSH_INTERVAL_SECONDS = int(os.getenv("FLUSH_INTERVAL_SECONDS", "60"))  # max seconds between flushes
RETRY_SECONDS = 10  # wait between two attempts when HDFS refuses a write
# A flush also downloads the images of up to BATCH_SIZE posts. Past this delay Kafka
# takes the partitions back and sends the same batch again.
MAX_POLL_INTERVAL_MS = 60 * 60 * 1000

# ── Shutdown ────────────────────────────────────────────────────────────────
shutdown_event = threading.Event()


def _handle_signal(signum, frame):
    logger.info("Shutdown signal received")
    shutdown_event.set()


signal.signal(signal.SIGINT, _handle_signal)
signal.signal(signal.SIGTERM, _handle_signal)


# ── Parquet schema definitions ──────────────────────────────────────────────
POST_SCHEMA = pa.schema([
    ("id", pa.string()),
    ("title", pa.string()),
    ("selftext", pa.string()),
    ("author", pa.string()),
    ("score", pa.int64()),
    ("upvote_ratio", pa.float64()),
    ("num_comments", pa.int64()),
    ("subreddit", pa.string()),
    ("subreddit_normalized", pa.string()),
    ("subreddit_id", pa.string()),
    ("created_utc", pa.string()),
    ("url", pa.string()),
    ("permalink", pa.string()),
    ("domain", pa.string()),
    ("is_self", pa.bool_()),
    ("is_video", pa.bool_()),
    ("over_18", pa.bool_()),
    ("spoiler", pa.bool_()),
    ("stickied", pa.bool_()),
    ("link_flair_text", pa.string()),
    ("author_flair_text", pa.string()),
    ("total_awards_received", pa.int64()),
    ("gilded", pa.int64()),
    ("distinguished", pa.string()),
    ("edited", pa.bool_()),
    ("locked", pa.bool_()),
    ("archived", pa.bool_()),
    # ── Image/media fields ──
    ("image_urls", pa.string()),             # JSON-encoded list of image URLs
    ("image_count", pa.int64()),
    ("media_type", pa.string()),             # text, image, gallery, video, link
    ("has_media", pa.bool_()),
    ("image_hdfs_paths", pa.string()),       # JSON-encoded list of HDFS paths where images are stored
    # ────────────────────────
    ("content_type", pa.string()),
    ("ingested_at", pa.string()),
])

COMMENT_SCHEMA = pa.schema([
    ("id", pa.string()),
    ("body", pa.string()),
    ("author", pa.string()),
    ("score", pa.int64()),
    ("subreddit", pa.string()),
    ("subreddit_normalized", pa.string()),
    ("subreddit_id", pa.string()),
    ("post_id", pa.string()),
    ("post_title", pa.string()),
    ("link_id", pa.string()),
    ("parent_id", pa.string()),
    ("is_top_level", pa.bool_()),
    ("depth", pa.int64()),
    ("created_utc", pa.string()),
    ("permalink", pa.string()),
    ("is_submitter", pa.bool_()),
    ("stickied", pa.bool_()),
    ("total_awards_received", pa.int64()),
    ("gilded", pa.int64()),
    ("distinguished", pa.string()),
    ("edited", pa.bool_()),
    ("author_flair_text", pa.string()),
    ("controversiality", pa.int64()),
    ("is_deleted", pa.bool_()),
    ("content_type", pa.string()),
    ("ingested_at", pa.string()),
])

POST_UPDATE_SCHEMA = pa.schema([
    ("id", pa.string()),
    ("original_score", pa.int64()),
    ("original_num_comments", pa.int64()),
    ("original_upvote_ratio", pa.float64()),
    ("updated_score", pa.int64()),
    ("updated_upvote_ratio", pa.float64()),
    ("updated_num_comments", pa.int64()),
    ("score_growth", pa.int64()),
    ("subreddit", pa.string()),
    ("created_utc", pa.string()),
    ("updated_at", pa.string()),
    ("content_type", pa.string()),
])


# ── HDFS helpers ────────────────────────────────────────────────────────────
def create_hdfs_client() -> InsecureClient:
    """Create and return an HDFS client."""
    return InsecureClient(HDFS_URL, user=HDFS_USER)


def wait_for_hdfs(timeout: int = 180):
    """Block until HDFS namenode is reachable."""
    logger.info("Waiting for HDFS at %s ...", HDFS_URL)
    start = time.time()
    while time.time() - start < timeout:
        try:
            client = create_hdfs_client()
            client.status("/")
            logger.info("HDFS is ready")
            return client
        except Exception:
            pass
        time.sleep(5)
    raise RuntimeError(f"HDFS not reachable at {HDFS_URL} after {timeout}s")


def ensure_hdfs_directory(client: InsecureClient, path: str):
    """Create an HDFS directory if it doesn't exist."""
    try:
        client.makedirs(path)
    except Exception:
        pass  # directory may already exist


# ── Image download helpers ──────────────────────────────────────────────────
IMAGE_EXT_MAP = {
    'image/jpeg': '.jpg',
    'image/png': '.png',
    'image/gif': '.gif',
    'image/webp': '.webp',
    'image/bmp': '.bmp',
}


def detect_image_extension(url: str, content_type: str = '') -> str:
    """Determine file extension from URL or Content-Type header."""
    # Try from Content-Type header first
    for mime, ext in IMAGE_EXT_MAP.items():
        if mime in content_type:
            return ext
    # Try from URL
    url_lower = url.lower().split('?')[0]  # remove query params
    for ext in ('.jpg', '.jpeg', '.png', '.gif', '.webp', '.bmp'):
        if url_lower.endswith(ext):
            return ext
    return '.jpg'  # default fallback


def download_and_store_image(
    client: InsecureClient,
    image_url: str,
    post_id: str,
    index: int = 0,
) -> str | None:
    """
    Download a single image and store it in HDFS.
    Returns the HDFS path where the image was stored, or None on failure.
    """
    try:
        headers = {
            'User-Agent': 'reddit-pipeline-image-downloader/1.0',
            'Accept': 'image/*',
        }
        response = requests.get(image_url, timeout=15, headers=headers, stream=True)

        if response.status_code != 200:
            logger.warning(
                "Image download HTTP %d for post %s: %s",
                response.status_code, post_id, image_url[:100],
            )
            return None

        content_type = response.headers.get('Content-Type', '')
        if 'image' not in content_type and 'octet-stream' not in content_type:
            logger.warning(
                "Non-image Content-Type '%s' for post %s: %s",
                content_type, post_id, image_url[:100],
            )
            return None

        ext = detect_image_extension(image_url, content_type)
        now = datetime.now(timezone.utc)

        hdfs_dir = (
            f"{HDFS_BASE_PATH}/images/"
            f"year={now.year}/month={now.month:02d}/day={now.day:02d}"
        )
        ensure_hdfs_directory(client, hdfs_dir)

        filename = f"{post_id}_{index}{ext}"
        hdfs_path = f"{hdfs_dir}/{filename}"

        # Write image bytes to HDFS
        image_data = BytesIO(response.content)
        client.write(hdfs_path, data=image_data, overwrite=True)

        logger.info(
            "  Image stored: %s (%d KB)",
            hdfs_path, len(response.content) // 1024,
        )
        return hdfs_path

    except requests.exceptions.Timeout:
        logger.warning("Image download timeout for post %s: %s", post_id, image_url[:100])
        return None
    except Exception as e:
        logger.warning("Image download failed for post %s: %s — %s", post_id, image_url[:100], e)
        return None


def download_images_for_record(
    client: InsecureClient,
    record: dict,
) -> list[str]:
    """
    Download all images for a post record.
    Returns a list of HDFS paths where images were stored.
    """
    image_urls = record.get("image_urls", [])
    if not image_urls:
        return []

    # Handle case where image_urls is a JSON string (from Kafka)
    if isinstance(image_urls, str):
        try:
            image_urls = json.loads(image_urls)
        except (json.JSONDecodeError, TypeError):
            return []
    if not isinstance(image_urls, list):
        return []

    post_id = record.get("id", "unknown")
    hdfs_paths = []

    for i, url in enumerate(image_urls):
        if not isinstance(url, str):
            continue
        path = download_and_store_image(client, url, post_id, index=i)
        if path:
            hdfs_paths.append(path)

    return hdfs_paths


def build_table(records: list[dict], schema: pa.Schema) -> pa.Table:
    """Convert records to an Arrow table. Raises if one of them does not fit the schema."""
    rows = []
    for record in records:
        row = {name: record.get(name) for name in schema.names}
        if "image_urls" in row and not isinstance(row["image_urls"], str):
            # Convert image_urls list to JSON string for Parquet storage
            row["image_urls"] = json.dumps(row["image_urls"] or [])
        rows.append(row)
    return pa.Table.from_pylist(rows, schema=schema)


def split_valid_records(records: list[dict], schema: pa.Schema) -> tuple[list[dict], list[dict]]:
    """Separate the records that fit the schema from those that do not."""
    valid, rejected = [], []
    for record in records:
        try:
            build_table([record], schema)
            valid.append(record)
        except Exception as e:
            logger.error("Record %s rejected: %s", record.get("id"), e)
            rejected.append(record)
    return valid, rejected


def upload_to_hdfs(client: InsecureClient, path: str, data: bytes):
    """
    Write a file under a temporary name, then rename it. If the process dies during
    the upload, Spark and pandas ignore the partial file (its name starts with "_").
    """
    directory, filename = path.rsplit("/", 1)
    ensure_hdfs_directory(client, directory)
    tmp_path = f"{directory}/_{filename}.tmp"
    client.write(tmp_path, data=data, overwrite=True)
    client.rename(tmp_path, path)


def write_parquet_to_hdfs(
    client: InsecureClient,
    records: list[dict],
    content_type: str,
):
    """
    Write a batch of records to HDFS as a Parquet file.
    Partitioned by year/month/day.
    Records that do not fit the schema go to {HDFS_BASE_PATH}/rejected as JSON lines:
    one of them must not block the whole batch.
    """
    if not records:
        return

    now = datetime.now(timezone.utc)
    batch_id = uuid.uuid4().hex[:12]
    partition = f"year={now.year}/month={now.month:02d}/day={now.day:02d}"

    # Choose schema
    if content_type == "post":
        schema = POST_SCHEMA
        base_dir = f"{HDFS_BASE_PATH}/posts"
    elif content_type == "post_update":
        schema = POST_UPDATE_SCHEMA
        base_dir = f"{HDFS_BASE_PATH}/post_updates"
    else:
        schema = COMMENT_SCHEMA
        base_dir = f"{HDFS_BASE_PATH}/comments"

    records, rejected = split_valid_records(records, schema)
    if rejected:
        lines = "".join(json.dumps(r) + "\n" for r in rejected)
        path = f"{HDFS_BASE_PATH}/rejected/{partition}/{content_type}_{batch_id}.jsonl"
        upload_to_hdfs(client, path, lines.encode("ascii"))
        logger.error("%d %s records rejected → %s", len(rejected), content_type, path)
    if not records:
        return

    # ── For posts: download images and record HDFS paths ──
    if content_type == "post":
        images_downloaded = 0
        for record in records:
            hdfs_paths = download_images_for_record(client, record)
            record["image_hdfs_paths"] = json.dumps(hdfs_paths)
            images_downloaded += len(hdfs_paths)

        if images_downloaded > 0:
            logger.info("  Downloaded %d images for %d posts", images_downloaded, len(records))

    # Write to buffer, then upload to HDFS
    buf = BytesIO()
    pq.write_table(build_table(records, schema), buf, compression="snappy")

    full_path = f"{base_dir}/{partition}/batch_{batch_id}_{now.strftime('%H%M%S')}.parquet"
    upload_to_hdfs(client, full_path, buf.getvalue())

    logger.info(
        "Wrote %d %s records → %s (%d bytes)",
        len(records), content_type, full_path, buf.getbuffer().nbytes,
    )


def flush(client: InsecureClient, consumer: Consumer, buffers: dict[str, list[dict]]) -> int:
    """
    Write every buffer to HDFS, then commit the Kafka offsets. Returns the number of records.

    The commit covers all the messages polled so far, so it must stay after the
    last write: if a write raises, nothing is committed and Kafka keeps the messages.
    """
    written = 0
    for content_type, records in buffers.items():
        if records:
            write_parquet_to_hdfs(client, records, content_type)
            written += len(records)
            records.clear()

    try:
        consumer.commit(asynchronous=False)
    except KafkaException as e:
        # The data is in HDFS. At worst these messages are read, and written, again.
        logger.warning("Offsets not committed: %s", e)
    return written


# ── Kafka helpers ───────────────────────────────────────────────────────────
def wait_for_kafka(bootstrap_servers: str, timeout: int = 120):
    """Block until Kafka is reachable."""
    from confluent_kafka import Producer as KProducer

    logger.info("Waiting for Kafka at %s ...", bootstrap_servers)
    start = time.time()
    while time.time() - start < timeout:
        try:
            p = KProducer({"bootstrap.servers": bootstrap_servers})
            metadata = p.list_topics(timeout=5)
            if metadata.topics is not None:
                logger.info("Kafka is ready")
                return
        except Exception:
            pass
        time.sleep(3)
    raise RuntimeError(f"Kafka not reachable after {timeout}s")


# ── Main loop ───────────────────────────────────────────────────────────────
def main():
    logger.info("=" * 60)
    logger.info("  HDFS Writer — Starting")
    logger.info("=" * 60)

    wait_for_kafka(KAFKA_BOOTSTRAP_SERVERS)
    hdfs_client = wait_for_hdfs()

    # Ensure base directories
    for sub in ("posts", "comments", "images", "post_updates"):
        ensure_hdfs_directory(hdfs_client, f"{HDFS_BASE_PATH}/{sub}")

    # Kafka consumer
    consumer_conf = {
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "group.id": CONSUMER_GROUP_ID,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,  # flush() commits, once the data is in HDFS
        "max.poll.interval.ms": MAX_POLL_INTERVAL_MS,
    }
    consumer = Consumer(consumer_conf)
    consumer.subscribe(INPUT_TOPICS)
    logger.info("Subscribed to topics: %s", INPUT_TOPICS)

    # Buffers
    buffers: dict[str, list[dict]] = {"post": [], "comment": [], "post_update": []}
    last_flush = time.time()
    total_written = 0

    try:
        while not shutdown_event.is_set():
            msg = consumer.poll(timeout=1.0)

            if msg is not None and not msg.error():
                try:
                    data = json.loads(msg.value().decode("utf-8"))
                    content_type = data.get("content_type", "")

                    if content_type in buffers:
                        buffers[content_type].append(data)
                except (ValueError, AttributeError, TypeError) as e:  # not JSON, or not an object
                    logger.warning("Failed to decode message: %s", e)
            elif msg is not None and msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    logger.error("Consumer error: %s", msg.error())

            # Flush conditions: batch size reached or time elapsed
            now = time.time()
            should_flush = (
                any(len(records) >= BATCH_SIZE for records in buffers.values())
                or (now - last_flush) >= FLUSH_INTERVAL_SECONDS
            )

            if should_flush and any(buffers.values()):
                try:
                    total_written += flush(hdfs_client, consumer, buffers)
                    last_flush = time.time()
                    logger.info("Total records written to HDFS: %d", total_written)
                except Exception as e:
                    # Wait before reading more: the buffers must not grow while HDFS is down.
                    logger.error("Failed to write to HDFS, retrying in %ds: %s", RETRY_SECONDS, e)
                    shutdown_event.wait(RETRY_SECONDS)

    except KeyboardInterrupt:
        pass
    finally:
        # Final flush
        try:
            if any(buffers.values()):
                total_written += flush(hdfs_client, consumer, buffers)
        except Exception as e:
            logger.error("Final flush failed, Kafka will send these messages again: %s", e)

        consumer.close()
        logger.info("HDFS Writer shut down cleanly. Total: %d records", total_written)


if __name__ == "__main__":
    main()
