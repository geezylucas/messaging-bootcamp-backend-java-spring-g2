package com.codigofacilito.messaging.rabbit;

import org.springframework.amqp.core.*;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Topología declarada por código (Spring AMQP la crea en el broker al conectarse):
 * productor → exchange "notifications" --(email)--> cola "emails.send"
 * si el mensaje se rechaza → exchange "notifications.dlx" → cola "emails.dead"
 */
@Configuration
public class RabbitTopology {

    public static final String EXCHANGE = "notifications";
    public static final String EMAIL_ROUTING_KEY = "email";
    public static final String QUEUE = "emails.send";
    public static final String DEAD_EXCHANGE = "notifications.dlx";
    public static final String DEAD_QUEUE = "emails.dead";

    @Bean
    DirectExchange notificationsExchange() {
        return new DirectExchange(EXCHANGE);
    }

    @Bean
    DirectExchange deadLetterExchange() {
        return new DirectExchange(DEAD_EXCHANGE);
    }

    @Bean
    Queue emailsQueue() {
        return QueueBuilder.durable(QUEUE)
                .deadLetterExchange(DEAD_EXCHANGE)
                .deadLetterRoutingKey("dead")
                .build();
    }

    @Bean
    Queue emailsDeadQueue() {
        return QueueBuilder.durable(DEAD_QUEUE).build();
    }

    @Bean
    Binding emailsBinding() {
        return BindingBuilder.bind(emailsQueue()).to(notificationsExchange()).with(EMAIL_ROUTING_KEY);
    }

    @Bean
    Binding deadBinding() {
        return BindingBuilder.bind(emailsDeadQueue()).to(deadLetterExchange()).with("dead");
    }
}
