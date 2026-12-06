package ru.yandex.practicum.order.service;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.order.dto.CreateOrderRequest;
import ru.yandex.practicum.order.dto.OrderDto;
import ru.yandex.practicum.order.dto.OrderItemRequest;
import ru.yandex.practicum.order.entity.Order;
import ru.yandex.practicum.order.entity.OrderItem;
import ru.yandex.practicum.order.exception.NotFoundException;
import ru.yandex.practicum.order.mapper.OrderMapper;
import ru.yandex.practicum.order.repository.OrderRepository;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.Collection;

@RequiredArgsConstructor
@Service
@Transactional(readOnly = true)
public class OrderServiceImpl implements OrderService {

    private final OrderRepository orderRepository;

    @Override
    public Collection<OrderDto> getAllOrders() {
        Collection<Order> orders = orderRepository.findAll();
        return OrderMapper.toCollectionDto(orders);
    }

    @Override
    public OrderDto getOrderById(Long id) {
        Order order = orderRepository.findById(id).orElseThrow(() -> new NotFoundException("Заказ не найден: " + id));
        return OrderMapper.toOrderDto(order);
    }

    @Override
    public Collection<OrderDto> getOrdersByEmail(String email) {
        Collection<Order> orders = orderRepository.findAllByCustomerEmail(email);
        return OrderMapper.toCollectionDto(orders);
    }

    @Transactional
    @Override
    public OrderDto createOrder(CreateOrderRequest request) {

        BigDecimal totalPrice = BigDecimal.ZERO;

        Order order = new Order();
        order.setCustomerName(request.customerName());
        order.setCustomerEmail(request.customerEmail());
        order.setStatus("CREATED");
        order.setCreatedAt(LocalDateTime.now());

        for (OrderItemRequest itemRequest : request.items()) {
            OrderItem item = new OrderItem();
            item.setProductId(itemRequest.productId());
            item.setProductName(itemRequest.productName());
            item.setQuantity(itemRequest.quantity());
            item.setPrice(itemRequest.price());

            order.addItem(item);
            totalPrice = totalPrice.add(
                    itemRequest.price().multiply(BigDecimal.valueOf(itemRequest.quantity()))
            );
        }

        order.setTotalPrice(totalPrice);

        Order createdOrder = orderRepository.save(order);

        return OrderMapper.toOrderDto(createdOrder);
    }
}
