package com.codigofacilito.messaging.order;

import com.codigofacilito.messaging.kafka.KafkaConfig;
import com.codigofacilito.messaging.rabbit.RabbitTopology;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import tools.jackson.databind.json.JsonMapper;

import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Unit test puro (módulo 9): sin broker, solo verificamos qué se publica. */
@ExtendWith(MockitoExtension.class)
class OrderServiceTests {

    @Mock KafkaTemplate<String, OrderCreated> kafka;
    @Mock RabbitTemplate rabbit;

    @Test
    void publicaElEventoEnKafkaUsandoElClienteComoClave() {
        when(kafka.send(eq(KafkaConfig.ORDERS_TOPIC), any(String.class), any(OrderCreated.class)))
                .thenReturn(new CompletableFuture<>());   // nunca completa: no importa para este test
        var service = new OrderService(kafka, rabbit, JsonMapper.builder().build());

        String id = service.create(new CreateOrderRequest("ana", "café", 2));

        ArgumentCaptor<OrderCreated> event = ArgumentCaptor.forClass(OrderCreated.class);
        verify(kafka).send(eq(KafkaConfig.ORDERS_TOPIC), eq("ana"), event.capture());
        assertThat(event.getValue().orderId()).isEqualTo(id);
        assertThat(event.getValue().item()).isEqualTo("café");
    }

    @Test
    void publicaLaTareaDeCorreoEnRabbit() {
        when(kafka.send(any(String.class), any(String.class), any(OrderCreated.class)))
                .thenReturn(new CompletableFuture<>());
        var service = new OrderService(kafka, rabbit, JsonMapper.builder().build());

        service.create(new CreateOrderRequest("ana", "café", 1));

        verify(rabbit).convertAndSend(eq(RabbitTopology.EXCHANGE), eq(RabbitTopology.EMAIL_ROUTING_KEY), any(Object.class));
    }
}
