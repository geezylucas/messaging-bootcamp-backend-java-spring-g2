package com.codigofacilito.messaging.kafka;

import com.codigofacilito.messaging.order.OrderCreated;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Publicación/suscripción sobre un log: DOS grupos de consumidores leen el MISMO topic
 * y cada uno recibe TODOS los eventos, de forma independiente.
 */
@Component
public class OrderEventsListeners {

    private static final Logger log = LoggerFactory.getLogger(OrderEventsListeners.class);
    private final AtomicLong analyticsCount = new AtomicLong();

    @KafkaListener(topics = KafkaConfig.ORDERS_TOPIC, groupId = "notifications")
    public void notifications(OrderCreated event,
                              @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                              @Header(KafkaHeaders.OFFSET) long offset) {
        log.info("[notifications] p{}@{} → avisar a {} de {} x{}", partition, offset,
                event.customer(), event.item(), event.quantity());
        if ("poison".equalsIgnoreCase(event.item())) {
            throw new IllegalStateException("Pedido envenenado: " + event.orderId());
        }
    }

    @KafkaListener(topics = KafkaConfig.ORDERS_TOPIC, groupId = "payments")
    public void analytics(OrderCreated event,
                          @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                          @Header(KafkaHeaders.OFFSET) long offset) {
        log.info("[analytics]  event{}   p{}@{} → total de pedidos vistos: {}", event, partition, offset,
                analyticsCount.incrementAndGet());
    }

    /**
     * Lee los mensajes que no se pudieron procesar (Dead Letter Topic).
     */
    @KafkaListener(topics = KafkaConfig.ORDERS_TOPIC + "-dlt", groupId = "dead-letters")
    public void deadLetters(OrderCreated event) {
        log.warn("[DLT] mensaje enviado a revisión manual: {}", event);
    }
}
