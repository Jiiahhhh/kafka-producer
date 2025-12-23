package kafka.producer

import grails.gorm.transactions.Transactional
import groovy.util.logging.Slf4j
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.Producer
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.serialization.StringSerializer
import org.springframework.beans.factory.annotation.Value

@Slf4j
@Transactional
class KafkaProduceService {

    @Value('${environments.development.application.kafka.host}')
    private String kafkaHost

    @Value('${environments.development.application.kafka.topics.activities}')
    private String activitiesTopic

    @Value('${environments.development.application.kafka.topics.checkData}')
    private String checkDataTopic

    def produceActivity(String value) {
        println("→ Sending to topic: ${activitiesTopic}")
        produce(activitiesTopic, value)
    }

    def produceCheckData(String value) {
        println("→ Sending to topic: ${checkDataTopic}")
        produce(checkDataTopic, value)
    }

    def produce(String topics, String value) {
        Properties props = new Properties()
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaHost)
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName())
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName())

        Producer<String, String> producer = new KafkaProducer<>(props)
        producer.send(new ProducerRecord<String, String>(topics, value))
        println("✓ Message sent to: ${topics}")
        producer.close()
    }
}