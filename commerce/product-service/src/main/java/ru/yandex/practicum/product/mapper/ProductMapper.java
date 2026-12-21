package ru.yandex.practicum.product.mapper;

import ru.yandex.practicum.product.dto.CategoryDto;
import ru.yandex.practicum.product.dto.ProductDto;
import ru.yandex.practicum.product.entity.Product;

import java.util.Collection;

public final class ProductMapper {


    public static ProductDto toDto(Product product) {

        CategoryDto categoryDto = product.getCategory() != null
                ? CategoryMapper.toDto(product.getCategory())
                : null;

        return new ProductDto(product.getId(),
                product.getName(),
                product.getDescription(),
                product.getPrice(),
                categoryDto,
                product.getImageUrl(),
                product.getActive());
    }

    public static Collection<ProductDto> toCollectionDto(Collection<Product> products) {
        return products.stream()
                .map(ProductMapper::toDto)
                .toList();
    }
}
