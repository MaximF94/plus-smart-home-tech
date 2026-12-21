package ru.yandex.practicum.order.mapper;

import ru.yandex.practicum.order.dto.OrderDto;
import ru.yandex.practicum.order.dto.OrderItemDto;
import ru.yandex.practicum.order.entity.Order;
import ru.yandex.practicum.order.entity.OrderItem;

import java.util.Collection;
import java.util.List;

public final class OrderMapper {

    public static OrderItemDto toItemDto(OrderItem item) {
        return new OrderItemDto(
                item.getId(),
                item.getProductId(),
                item.getProductName(),
                item.getQuantity(),
                item.getPrice()
        );
    }

    public static OrderDto toOrderDto(Order order) {

        List<OrderItemDto> items = order.getItems().stream()
                .map(OrderMapper::toItemDto)
                .toList();

        return new OrderDto(
                order.getId(),
                order.getCustomerName(),
                order.getCustomerEmail(),
                order.getStatus(),
                order.getTotalPrice(),
                order.getStatusDetails(),
                order.getCreatedAt(),
                items
        );
    }

    public static Collection<OrderDto> toCollectionDto(Collection<Order> orders) {
        return orders.stream()
                .map(OrderMapper::toOrderDto)
                .toList();
    }
}
