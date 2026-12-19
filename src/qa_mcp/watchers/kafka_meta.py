"""Topic and partition metadata read from one fetch.

`AIOKafkaConsumer.topics()` fetches fresh cluster metadata but does not store it in the client's
cache, so `partitions_for_topic()` right after it can return None for a topic that exists (the
cache only learns it on the next periodic refresh). Reading both from the same fetch avoids that
race. aiokafka 0.15 builds `topics()` on the same `_client.fetch_all_metadata()` call.
"""

from typing import Any

from aiokafka import AIOKafkaConsumer


async def topic_partitions(consumer: AIOKafkaConsumer) -> dict[str, set[int]]:
    """Every visible topic with its partition ids (empty set when the broker lists none yet)."""
    client: Any = consumer._client
    cluster: Any = await client.fetch_all_metadata()
    return {
        str(topic): set(cluster.partitions_for_topic(topic) or ()) for topic in cluster.topics()
    }
