package kafka.producer

import grails.async.Promise
import grails.converters.JSON
import groovy.util.logging.Slf4j
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.consumer.ConsumerRecords
import org.apache.kafka.clients.consumer.KafkaConsumer

import java.time.Duration

import static grails.async.Promises.*
import grails.gorm.transactions.Transactional
import groovy.json.JsonSlurper
import org.apache.kafka.common.serialization.StringDeserializer
import org.springframework.beans.factory.annotation.Value

@Slf4j
@Transactional
class KafkaConsumeService {

    @Value('${environments.development.application.kafka.host}')
    private String kafkaHost

    @Value('${environments.development.application.kafka.topics.requestCheck}')
    private String requestCheckTopic

    @Value('${environments.development.application.kafka.groupId}')
    private String groupId

    def kafkaProduceService

    private JsonSlurper slurper = new JsonSlurper()

    def consumeRequestCheckData() {
        println("Consumer started - Listening to: ${requestCheckTopic}")

        Promise promise = task {
            try {
                Properties props = new Properties()
                props.setProperty(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaHost)
                props.setProperty(ConsumerConfig.GROUP_ID_CONFIG, groupId)
                props.setProperty(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true")
                props.setProperty(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")
                props.setProperty(ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG, "1000")
                props.setProperty(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName())
                props.setProperty(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName())

                KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)
                consumer.subscribe([requestCheckTopic])

                while(true) {
                    ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500))

                    for (ConsumerRecord<String, String> record : records) {
                        println("========================================")
                        println("Message received: ${record.value()}")

                        def recordValue = slurper.parseText(record.value())

                        if (recordValue.action == "CHECK_PRODUCT" && recordValue.sku) {
                            println("[CHECK_PRODUCT] Looking for SKU: ${recordValue.sku}")

                            Product.withNewSession {session ->
                                Product product = Product.findBySku(recordValue.sku)

                                if (product) {
                                    println("✓ Product found: ${product.name}")

                                    def data = [:]
                                    data.action = "CHECK_DATA"
                                    data.data = product

                                    JSON value = data as JSON
                                    kafkaProduceService.produceCheckData(value.toString())
                                } else {
                                    println("✗ Product not found for SKU: ${recordValue.sku}")
                                }
                            }
                        } else if (recordValue.action == "SYNC_ALL") {
                            println("[SYNC_ALL] Syncing all products...")

                            Product.withNewSession { session ->
                                def products = Product.list()
                                println("Total products: ${products.size()}")

                                products.each { product ->
                                    def data = [:]
                                    data.action = "SYNC"
                                    data.data = product

                                    JSON value = data as JSON
                                    kafkaProduceService.produceCheckData(value.toString())
                                }
                                println("✓ All products synced")
                            }
                        }
                        println("========================================")
                    }
                }
            } catch (Exception e) {
                println("Consumer error: ${e.message}", e)
                e.printStackTrace()
            }
        }

        promise.onError {Throwable e ->
            println("Promise error: ${e.message}", e)
            e.printStackTrace()
        }

        promise.onComplete {
            println("Consumer completed")
        }
    }
}