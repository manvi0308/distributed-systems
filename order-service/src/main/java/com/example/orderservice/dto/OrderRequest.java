package com.example.orderservice.dto;

import jakarta.validation.constraints.*;
import lombok.Data;

/**
 * Data Transfer Object for incoming order requests.
 *
 * WHY a separate DTO instead of using the Order entity directly?
 *   • The entity has fields the client shouldn't set (id, status, placedAt)
 *   • Keeps the API contract separate from the database schema
 *   • You can change one without breaking the other
 *
 * Validation annotations throw a 400 Bad Request automatically
 * if the client sends bad data — no if-else checks needed in code.
 */
@Data
public class OrderRequest {

    @NotBlank(message = "Customer name is required")
    private String customerName;

    @NotBlank(message = "Customer email is required")
    @Email(message = "Must be a valid email address")
    private String customerEmail;

    @NotBlank(message = "Product name is required")
    private String productName;

    @NotNull(message = "Quantity is required")
    @Min(value = 1, message = "Quantity must be at least 1")
    @Max(value = 100, message = "Quantity cannot exceed 100")
    private Integer quantity;

    @NotNull(message = "Price per unit is required")
    @DecimalMin(value = "0.01", message = "Price must be greater than 0")
    private Double pricePerUnit;
}
