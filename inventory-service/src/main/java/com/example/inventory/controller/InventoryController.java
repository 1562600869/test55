package com.example.inventory.controller;

import com.example.inventory.service.InventoryService;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/inventory")
@RequiredArgsConstructor
public class InventoryController {

    private final InventoryService inventoryService;

    @GetMapping("/{productId}")
    public ResponseEntity<Integer> getStock(@PathVariable String productId) {
        return ResponseEntity.ok(inventoryService.getStock(productId));
    }

    @PostMapping("/{productId}/set")
    public ResponseEntity<Void> setStock(@PathVariable String productId, @RequestParam Integer quantity) {
        inventoryService.setStock(productId, quantity);
        return ResponseEntity.ok().build();
    }
}
