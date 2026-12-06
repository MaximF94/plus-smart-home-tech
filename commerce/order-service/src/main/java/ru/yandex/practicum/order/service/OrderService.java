package ru.yandex.practicum.order.service;

import ru.yandex.practicum.order.dto.CreateOrderRequest;
import ru.yandex.practicum.order.dto.OrderDto;

import java.util.Collection;

public interface OrderService {

    Collection<OrderDto> getAllOrders();

    OrderDto getOrderById(Long id);

    Collection<OrderDto> getOrdersByEmail(String email);

    OrderDto createOrder(CreateOrderRequest request);
}
