package kafka.producer

class BootStrap {

    KafkaConsumeService kafkaConsumeService

    def init = { servletContext ->

        println("Kafka Producer Application Initialized.")
        try {
            // Initialization logic here
            kafkaConsumeService.consumeRequestCheckData()
            println("Kafka Producer is up and running.")
        } catch (Exception e) {
            println("Error during Kafka Producer initialization: ${e.message}")
            e.printStackTrace()
        }
    }
    def destroy = {
    }
}
