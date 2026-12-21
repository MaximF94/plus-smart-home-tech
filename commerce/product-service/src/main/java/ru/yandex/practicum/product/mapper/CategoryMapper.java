package ru.yandex.practicum.product.mapper;

import ru.yandex.practicum.product.dto.CategoryDto;
import ru.yandex.practicum.product.entity.Category;

import java.util.Collection;

public final class CategoryMapper {

    public static CategoryDto toDto(Category category) {
        return new CategoryDto(category.getId(), category.getName(), category.getDescription());
    }

    public static Category fromDto(CategoryDto categoryDto) {
        return new Category(categoryDto.id(), categoryDto.name(), categoryDto.description());
    }

    public static Collection<CategoryDto> toCollectionDto(Collection<Category> categories) {
        return categories.stream().map(CategoryMapper::toDto).toList();
    }
}
