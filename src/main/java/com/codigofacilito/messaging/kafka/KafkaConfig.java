package com.codigofacilito.messaging.kafka;

import com.codigofacilito.messaging.order.OrderCreated;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

@Configuration(proxyBeanMethods = false)
public class KafkaConfig {

    public static final String ORDERS_TOPIC = "orders.created";

    /**
     * 3 particiones: hasta 3 consumidores del mismo grupo trabajan en paralelo.
     */
    @Bean
    NewTopic ordersTopic() {
        return TopicBuilder.name(ORDERS_TOPIC).partitions(3).replicas(1).build();
    }

    /**
     * Dead Letter Topic: mismas particiones que el original (el recoverer conserva el número).
     */
    @Bean
    NewTopic ordersDeadLetterTopic() {
        return TopicBuilder.name(ORDERS_TOPIC + "-dlt").partitions(3).replicas(1).build();
    }

    /**
     * Si un mensaje falla: 2 reintentos con 1 s de espera y luego se publica en orders.created-dlt
     * (sufijo por defecto de DeadLetterPublishingRecoverer en Spring Kafka 4).
     * Spring Boot asocia este CommonErrorHandler con el factory de @KafkaListener por defecto.
     */
    @Bean
    DefaultErrorHandler kafkaErrorHandler(KafkaTemplate<String, OrderCreated> template) {
        return new DefaultErrorHandler(new DeadLetterPublishingRecoverer(template), new FixedBackOff(1000L, 2L));
    }
}
