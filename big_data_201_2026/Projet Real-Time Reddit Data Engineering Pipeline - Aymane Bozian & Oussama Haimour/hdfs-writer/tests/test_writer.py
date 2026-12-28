"""Tests of the HDFS writer, without Kafka or HDFS.

Needs: pip install -r requirements.txt pytest
Run from the hdfs-writer folder:  python -m pytest tests
"""

import json
import sys
from io import BytesIO
from pathlib import Path

import pyarrow.parquet as pq
import pytest
from confluent_kafka import KafkaError, KafkaException

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import writer  # noqa: E402


class FakeHdfs:
    """Files in memory. `fail_on`: refuse the writes whose path contains this text."""

    def __init__(self, fail_on=None):
        self.files, self.fail_on = {}, fail_on

    def makedirs(self, path):
        pass

    def write(self, path, data, overwrite=False):
        if self.fail_on and self.fail_on in path:
            self.files[path] = data[:10]  # partial upload
            raise OSError("HDFS is down")
        self.files[path] = data

    def rename(self, source, target):
        self.files[target] = self.files.pop(source)

    def rows(self, folder):
        return [row for path, data in self.files.items() if f"/{folder}/" in path and path.endswith(".parquet")
                for row in pq.read_table(BytesIO(data)).to_pylist()]


class FakeConsumer:
    def __init__(self, hdfs, error=None):
        self.hdfs, self.error, self.commits = hdfs, error, []

    def commit(self, asynchronous):
        assert asynchronous is False
        self.commits.append(sorted(self.hdfs.files))
        if self.error:
            raise self.error


def buffers(posts=(), comments=()):
    return {"post": list(posts), "comment": list(comments), "post_update": []}


POST = {"id": "p1", "title": "Hello", "score": 3, "content_type": "post", "image_urls": []}
COMMENT = {"id": "c1", "body": "Nice", "score": 1, "content_type": "comment"}


def test_offsets_are_committed_once_everything_is_written():
    hdfs = FakeHdfs()
    consumer, data = FakeConsumer(hdfs), buffers([POST], [COMMENT])
    assert writer.flush(hdfs, consumer, data) == 2
    assert len(consumer.commits) == 1 and len(consumer.commits[0]) == 2  # both files already there
    assert not any(data.values())


def test_nothing_is_committed_when_a_write_fails():
    hdfs = FakeHdfs(fail_on="/comments/")
    consumer, data = FakeConsumer(hdfs), buffers([POST], [COMMENT])
    with pytest.raises(OSError):
        writer.flush(hdfs, consumer, data)
    assert consumer.commits == []
    assert data["comment"] == [COMMENT]  # kept for the next attempt
    # the partial upload has a name that Spark and pandas ignore
    assert [p for p in hdfs.files if "/comments/" in p and not p.rsplit("/", 1)[1].startswith("_")] == []

    hdfs.fail_on = None
    assert writer.flush(hdfs, consumer, data) == 1
    assert len(consumer.commits) == 1
    assert [row["id"] for row in hdfs.rows("comments")] == ["c1"]


def test_a_refused_commit_does_not_stop_the_writer():
    hdfs = FakeHdfs()
    consumer = FakeConsumer(hdfs, KafkaException(KafkaError(KafkaError._NO_OFFSET)))
    assert writer.flush(hdfs, consumer, buffers([POST])) == 1


@pytest.mark.parametrize("bad", [{"score": "many"}, {"title": {"a": 1}}, {"score": 2**70}, {"title": "\ud800"}])
def test_a_bad_record_does_not_block_the_batch(bad):
    hdfs = FakeHdfs()
    consumer = FakeConsumer(hdfs)
    writer.flush(hdfs, consumer, buffers([POST, {**POST, "id": "bad", **bad}, {**POST, "id": "p2"}]))
    assert [row["id"] for row in hdfs.rows("posts")] == ["p1", "p2"]
    [rejected] = [data for path, data in hdfs.files.items() if "/rejected/" in path]
    assert json.loads(rejected) == {**POST, "id": "bad", **bad}
    assert len(consumer.commits) == 1


def test_values_are_kept(monkeypatch):
    monkeypatch.setattr(writer, "download_and_store_image", lambda client, url, post_id, index: f"/img/{index}")
    hdfs = FakeHdfs()
    writer.write_parquet_to_hdfs(hdfs, [
        {**POST, "score": 2**60, "upvote_ratio": 1, "image_urls": ["http://a", 5]},
        {"id": "p2", "score": None, "image_urls": '["http://b"]', "unknown": 1},
        {"id": "p3", "score": 4.0, "image_urls": 7},
    ], "post")
    first, second, third = hdfs.rows("posts")
    assert (first["score"], first["upvote_ratio"], first["image_hdfs_paths"]) == (2**60, 1.0, '["/img/0"]')
    assert (second["score"], second["title"], second["image_urls"]) == (None, None, '["http://b"]')
    assert (third["score"], third["image_hdfs_paths"]) == (4, "[]")
