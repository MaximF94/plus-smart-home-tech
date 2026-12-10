package ru.yandex.practicum.product.service;

import ru.yandex.practicum.product.dto.CreateProductRequest;
import ru.yandex.practicum.product.dto.ProductDto;
import ru.yandex.practicum.product.dto.UpdateProductRequest;

import java.util.Collection;

public interface ProductService {

    Collection<ProductDto> getAllActiveProducts();
    ProductDto getProductById(Long id);
    Collection<ProductDto> getProductsByCategory(Long categoryId);
    Collection<ProductDto> searchProducts(String query);
    ProductDto createProduct(CreateProductRequest request);
    ProductDto updateProduct(Long id, UpdateProductRequest request);
}
