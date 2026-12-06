package ru.yandex.practicum.inventory.mapper;

import ru.yandex.practicum.inventory.dto.InventoryDto;
import ru.yandex.practicum.inventory.entity.Inventory;

import java.util.Collection;

public final class InventoryMapper {

    public static InventoryDto toDto(Inventory inventory) {
        int available = inventory.getQuantity() - inventory.getReservedQuantity();
        return new InventoryDto(inventory.getId(),
                inventory.getProductId(),
                inventory.getQuantity(),
                inventory.getReservedQuantity(),
                available);
    }

    public static Collection<InventoryDto> toCollectionDto (Collection<Inventory> inventories) {
        return inventories.stream().map(InventoryMapper::toDto).toList();
    }
}
