from confluent_kafka.admin import AdminClient, NewTopic
import logging

def setup_topics(broker="localhost:9092"):
    logging.basicConfig(level=logging.INFO)
    logger = logging.getLogger("TopicSetup")
    
    admin_client = AdminClient({"bootstrap.servers": broker})
    
    # Define topics as per Section 5 of documentation
    topic_names = ["raft-log", "raft-votes", "raft-heartbeat", "raft-state"]
    new_topics = [NewTopic(topic, num_partitions=1, replication_factor=1) for topic in topic_names]
    
    fs = admin_client.create_topics(new_topics)
    
    for topic, f in fs.items():
        try:
            f.result()  # The result itself is None
            logger.info(f"Topic {topic} created successfully.")
        except Exception as e:
            logger.warning(f"Failed to create topic {topic}: {e}")

if __name__ == "__main__":
    setup_topics()
