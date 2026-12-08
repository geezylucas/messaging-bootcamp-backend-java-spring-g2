package com.codigofacilito.messaging.order;

import java.time.Instant;

/**
 * Evento de dominio: algo que YA ocurrió (por eso va en pasado).
 */
public record OrderCreated(String orderId, String customer, String item, int quantity, Instant createdAt) {
}
