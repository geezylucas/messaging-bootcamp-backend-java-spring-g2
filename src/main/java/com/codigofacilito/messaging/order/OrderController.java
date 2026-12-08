package com.codigofacilito.messaging.order;

import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

@RestController
@RequestMapping("/api/orders")
public class OrderController {

    private final OrderService service;

    public OrderController(OrderService service) {
        this.service = service;
    }

    /** 202 Accepted: el pedido se aceptó y se procesará de forma asíncrona. */
    @PostMapping
    @ResponseStatus(HttpStatus.ACCEPTED)
    public Map<String, String> create(@Valid @RequestBody CreateOrderRequest request) {
        return Map.of("orderId", service.create(request));
    }
}
