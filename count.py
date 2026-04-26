from kafka import KafkaConsumer, TopicPartition

# Настройки подключения через SASL_PLAINTEXT + PLAIN
bootstrap_servers = '77.81.230.104:9092'
topic = 'athlete_event_results_mds6rdd'
tn1="athlete_event_results_mds6rdd"
tn2="athlete_stats_mds6rdd"

consumer = KafkaConsumer(
    bootstrap_servers=bootstrap_servers,
    security_protocol='SASL_PLAINTEXT',
    sasl_mechanism='PLAIN',
    sasl_plain_username='admin',
    sasl_plain_password='VawEzo1ikLtrA8Ug8THa'
)

def count_messages(consumer, topic):
# Получаем все партиции топика
    partitions = consumer.partitions_for_topic(topic)

    total_messages = 0

    for p in partitions:
        tp = TopicPartition(topic, p)
        consumer.assign([tp])
        consumer.seek_to_beginning(tp)
        start = consumer.position(tp)
        consumer.seek_to_end(tp)
        end = consumer.position(tp)
        total_messages += (end - start)

    print(f"Всего сообщений в топике '{topic}': {total_messages}")

count_messages(consumer, tn1)
count_messages(consumer, tn2)

consumer.close()
