package ru.yandex.practicum.inventory.service;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.inventory.dto.InventoryDto;
import ru.yandex.practicum.inventory.dto.ReserveRequest;
import ru.yandex.practicum.inventory.dto.ReserveResponse;
import ru.yandex.practicum.inventory.dto.UpdateInventoryRequest;
import ru.yandex.practicum.inventory.entity.Inventory;
import ru.yandex.practicum.inventory.exception.InsufficientStockException;
import ru.yandex.practicum.inventory.exception.NotFoundException;
import ru.yandex.practicum.inventory.mapper.InventoryMapper;
import ru.yandex.practicum.inventory.repository.InventoryRepository;

import java.util.Collection;

@RequiredArgsConstructor
@Service
@Transactional(readOnly = true)
public class InventoryServiceImpl implements InventoryService {

    private final InventoryRepository inventoryRepository;

    @Override
    public Collection<InventoryDto> getAllInventory() {
        Collection<Inventory> inventories = inventoryRepository.findAll();
        return InventoryMapper.toCollectionDto(inventories);
    }

    @Override
    public InventoryDto getInventoryByProductId(Long productId) {
        Inventory inventory = getInventoryOrThrow(productId);
        return InventoryMapper.toDto(inventory);
    }

    @Override
    @Transactional
    public InventoryDto createInventory(UpdateInventoryRequest request) {

        if (inventoryRepository.findByProductId(request.productId()).isPresent()) {
            throw new InsufficientStockException("Запись для товара уже существует: " + request.productId());
        }

        Inventory inventory = new Inventory();
        inventory.setProductId(request.productId());
        inventory.setQuantity(request.quantity());
        inventory.setReservedQuantity(0);

        Inventory saved = inventoryRepository.save(inventory);
        return InventoryMapper.toDto(saved);
    }

    @Override
    @Transactional
    public InventoryDto updateInventory(UpdateInventoryRequest request) {
        Inventory inventory = getInventoryOrThrow(request.productId());

        if (request.quantity() < inventory.getReservedQuantity()) {
            throw new InsufficientStockException(
                    "Нельзя установить количество " + request.quantity() +
                            " — уже зарезервировано " + inventory.getReservedQuantity());
        }

        inventory.setQuantity(request.quantity());

        Inventory saved = inventoryRepository.save(inventory);
        return InventoryMapper.toDto(saved);
    }

    @Override
    @Transactional
    public ReserveResponse reserve(ReserveRequest request) {

        Inventory inventory = getInventoryOrThrow(request.productId());

        int available = inventory.getQuantity() - inventory.getReservedQuantity();

        if (available < request.quantity()) {
            throw new InsufficientStockException(
                    "Недостаточно товара: доступно " + available + ", запрошено " + request.quantity());
        }

        inventory.setReservedQuantity(inventory.getReservedQuantity() + request.quantity());

        Inventory saved = inventoryRepository.save(inventory);

        int availableAfter = saved.getQuantity() - saved.getReservedQuantity();
        return new ReserveResponse(true, availableAfter, "Товар успешно зарезервирован");
    }

    private Inventory getInventoryOrThrow(Long productId) {
        return inventoryRepository.findByProductId(productId)
                .orElseThrow(() -> new NotFoundException("Остатки по товару не найдены: " + productId));
    }
}
