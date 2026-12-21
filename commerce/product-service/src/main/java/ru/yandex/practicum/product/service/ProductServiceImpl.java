package ru.yandex.practicum.product.service;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.product.dto.CreateProductRequest;
import ru.yandex.practicum.product.dto.ProductDto;
import ru.yandex.practicum.product.dto.UpdateProductRequest;
import ru.yandex.practicum.product.entity.Category;
import ru.yandex.practicum.product.entity.Product;
import ru.yandex.practicum.product.exception.NotFoundException;
import ru.yandex.practicum.product.mapper.ProductMapper;
import ru.yandex.practicum.product.repository.CategoryRepository;
import ru.yandex.practicum.product.repository.ProductRepository;

import java.util.Collection;

@RequiredArgsConstructor
@Service
@Transactional(readOnly = true)
public class ProductServiceImpl implements ProductService {

    private final ProductRepository productRepository;
    private final CategoryRepository categoryRepository;

    @Override
    public Collection<ProductDto> getAllActiveProducts() {
        Collection<Product> products = productRepository.findAllByActiveTrue();
        return ProductMapper.toCollectionDto(products);
    }

    @Override
    public ProductDto getProductById(Long id) {
        Product product = getProductOrThrow(id);
        return ProductMapper.toDto(product);
    }

    @Override
    public Collection<ProductDto> getProductsByCategory(Long categoryId) {
        Collection<Product> products = productRepository.findAllByCategoryId(categoryId);
        return ProductMapper.toCollectionDto(products);
    }

    @Override
    public Collection<ProductDto> searchProducts(String query) {
        Collection<Product> products = productRepository.findAllByNameContainingIgnoreCase(query);
        return ProductMapper.toCollectionDto(products);
    }

    @Override
    @Transactional
    public ProductDto createProduct(CreateProductRequest request) {

        Category category = null;

        if (request.categoryId() != null) {
            category = getCategoryById(request.categoryId());
        }

        Product product = new Product();
        product.setName(request.name());
        product.setDescription(request.description());
        product.setPrice(request.price());
        product.setCategory(category);
        product.setImageUrl(request.imageUrl());

        Product saved = productRepository.save(product);
        return ProductMapper.toDto(saved);
    }

    @Override
    @Transactional
    public ProductDto updateProduct(Long id, UpdateProductRequest request) {

        Product product = getProductOrThrow(id);

        if (request.name() != null) product.setName(request.name());
        if (request.description() != null) product.setDescription(request.description());
        if (request.price() != null) product.setPrice(request.price());
        if (request.categoryId() != null) product.setCategory(getCategoryById(request.categoryId()));
        if (request.imageUrl() != null) product.setImageUrl(request.imageUrl());
        if (request.active() != null) product.setActive(request.active());

        Product saved = productRepository.save(product);
        return ProductMapper.toDto(saved);
    }

    private Category getCategoryById (Long id) {
        return categoryRepository.findById(id).orElseThrow(() ->
                new NotFoundException("Категория не найдена: " + id));
    }

    private Product getProductOrThrow(Long id) {
        return productRepository.findById(id)
                .orElseThrow(() -> new NotFoundException("Продукт не найден: " + id));
    }
}
