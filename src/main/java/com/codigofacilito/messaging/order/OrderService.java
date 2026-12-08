package com.codigofacilito.messaging.order;

import com.codigofacilito.messaging.kafka.KafkaConfig;
import com.codigofacilito.messaging.rabbit.EmailTask;
import com.codigofacilito.messaging.rabbit.RabbitTopology;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;
import java.util.UUID;

/**
 * Publica DOS mensajes distintos por pedido, para comparar los modelos:
 * - Kafka: EVENTO "OrderCreated" en un log (varios grupos lo leen, se puede reproducir).
 * - RabbitMQ: TAREA "enviar correo" en una cola (un solo trabajador la consume y se borra).
 */
@Service
public class OrderService {

    private static final Logger log = LoggerFactory.getLogger(OrderService.class);

    private final KafkaTemplate<String, OrderCreated> kafka;
    private final RabbitTemplate rabbit;
    private final JsonMapper json;

    public OrderService(KafkaTemplate<String, OrderCreated> kafka, RabbitTemplate rabbit, JsonMapper json) {
        this.kafka = kafka;
        this.rabbit = rabbit;
        this.json = json;
    }

    public String create(CreateOrderRequest request) {
        var event = new OrderCreated(UUID.randomUUID().toString(), request.customer(),
                request.item(), request.quantity(), Instant.now());

        // La clave (cliente) decide la partición: mismo cliente → misma partición → mismo orden.
        kafka.send(KafkaConfig.ORDERS_TOPIC, event.customer(), event)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("No se pudo publicar {}", event.orderId(), ex);
                    } else {
                        log.info("Kafka ← orden {} en partición {} offset {}", event.orderId(),
                                result.getRecordMetadata().partition(), result.getRecordMetadata().offset());
                    }
                });

        String task = json.writeValueAsString(new EmailTask(event.orderId(), event.customer(), event.item()));
        rabbit.convertAndSend(RabbitTopology.EXCHANGE, RabbitTopology.EMAIL_ROUTING_KEY, task);
        log.info("RabbitMQ ← tarea de correo para la orden {}", event.orderId());

        return event.orderId();
    }
}
