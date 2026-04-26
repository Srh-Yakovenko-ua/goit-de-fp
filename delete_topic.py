from kafka.admin import KafkaAdminClient, ConfigResource, ConfigResourceType
from kafka import KafkaAdminClient, KafkaConsumer, TopicPartition

admin = KafkaAdminClient(
    bootstrap_servers='77.81.230.104:9092',
    security_protocol='SASL_PLAINTEXT',
    sasl_mechanism='PLAIN',
    sasl_plain_username='admin',
    sasl_plain_password='VawEzo1ikLtrA8Ug8THa'
)

#Создаём объект конфигурации для топика
# topic_config = ConfigResource(
#     ConfigResourceType.TOPIC,
#     'athlete_event_results_mds6rdd',
#     configs={'retention.ms': str(10*60*1000)}  # 1 секунда
# )

# # Применяем изменения
# admin.alter_configs([topic_config])
# print("Конфигурация топика изменена")
def deltopic(t,tn):
    topic_config = ConfigResource(
        ConfigResourceType.TOPIC,
        tn,
        configs={'retention.ms':t}  # 30 дней
    )

    admin.alter_configs([topic_config])
    print(f"Конфигурация топика {tn} изменена: retention.ms = {t}")

    tp = TopicPartition(tn, 0)  # укажи нужный partition
    admin.delete_records({tp: 0})  # удаляет все записи до offset 0

    # tp = TopicPartition(tn, 1)  # укажи нужный partition
    # admin.delete_records({tp: 0})  # удаляет все записи до offset 0

t=str(10*60*1000)
#t=str(1000)
tn1="athlete_event_results_mds6rdd"
tn2="athlete_stats_mds6rdd"
deltopic(t,tn1)
deltopic(t,tn2)

