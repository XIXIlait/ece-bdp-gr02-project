"""Wikipedia recent changes -> Kafka.

Reads the Wikimedia EventStreams "recentchange" feed (server-sent events),
keeps the edits and page creations of the main namespace (articles) of the
chosen wiki and sends them, as JSON, to a Kafka topic (key = page title).
"""

import argparse
import json
import os
import time

import requests
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

from imdb import config

STREAM_URL = "https://stream.wikimedia.org/v2/stream/recentchange"
USER_AGENT = ("ece-bdp-gr02-project/1.0 "
              "(https://github.com/XIXIlait/ece-bdp-gr02-project; "
              "student project)")
TOPIC = "wiki_changes"


def create_topic(bootstrap, topic=TOPIC, partitions=3):
    admin = AdminClient({"bootstrap.servers": bootstrap})
    if topic not in admin.list_topics(timeout=10).topics:
        futures = admin.create_topics(
            [NewTopic(topic, num_partitions=partitions,
                      replication_factor=1)])
        for future in futures.values():
            future.result()


def events(last_event_id=None):
    """Yield (event id, change) from the SSE stream, reconnecting on errors."""
    while True:
        headers = {"User-Agent": USER_AGENT, "Accept": "text/event-stream"}
        if last_event_id:
            headers["Last-Event-ID"] = last_event_id
        try:
            with requests.get(STREAM_URL, headers=headers, stream=True,
                              timeout=60) as response:
                event_id = None
                for line in response.iter_lines(decode_unicode=True):
                    if line.startswith("id: "):
                        event_id = line[4:]
                    elif line.startswith("data: "):
                        try:
                            change = json.loads(line[6:])
                        except json.JSONDecodeError:
                            continue
                        last_event_id = event_id
                        yield event_id, change
        except requests.RequestException as error:
            print(f"stream interrupted ({error}), reconnecting")
            time.sleep(5)


def run(minutes, wiki="en.wikipedia.org", namespace=0,
        bootstrap=config.KAFKA_BOOTSTRAP, topic=TOPIC):
    create_topic(bootstrap, topic)
    producer = Producer({"bootstrap.servers": bootstrap,
                         "compression.type": "lz4"})
    stop = time.time() + minutes * 60
    sent = seen = 0
    for _, change in events():
        seen += 1
        if (change.get("server_name") == wiki
                and change.get("namespace") == namespace
                and change.get("type") in ("edit", "new")):
            producer.produce(topic, key=change["title"].encode("utf-8"),
                             value=json.dumps(change).encode("utf-8"))
            producer.poll(0)
            sent += 1
            if sent % 500 == 0:
                print(f"producer: {sent:,} edits sent ({seen:,} events read)")
        if time.time() > stop:
            break
    producer.flush()
    print(f"producer: done, {sent:,} edits sent ({seen:,} events read)")
    return sent


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--minutes", type=float, default=20)
    parser.add_argument("--wiki", default="en.wikipedia.org")
    parser.add_argument("--bootstrap",
                        default=os.environ.get("KAFKA_BOOTSTRAP",
                                               config.KAFKA_BOOTSTRAP))
    args = parser.parse_args()
    run(args.minutes, args.wiki, bootstrap=args.bootstrap)


if __name__ == "__main__":
    main()
