import json
from confluent_kafka import Consumer, KafkaError


def multiple_groups(group_name):

    conf = {
        'bootstrap.servers': '127.0.0.1:9092',
        'group.id': group_name,
        'auto.offset.reset': 'earliest'
    }

    consumer = Consumer(conf)
    consumer.subscribe(['server-logs-raw'])

    print("Waiting for messages...")

    try:
        while True:
            msg= consumer.poll(1.0)
            if msg is None: continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    print(f"End of partition reached {msg.topic()} [{msg.partition()}]")
                    continue
                else:
                    print(f"Error: {msg.error()}")
                    break
            else:
                log_data = json.loads(msg.value().decode('utf-8'))
                print(f"Received log: {log_data}")

    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()

if __name__ == "__main__":
    group_name = input("Enter consumer group name: ")
    multiple_groups(group_name)
