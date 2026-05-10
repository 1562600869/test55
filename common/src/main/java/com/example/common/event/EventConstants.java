package com.example.common.event;

public class EventConstants {
    public static final String TOPIC_ORDER_CREATED = "order-created";
    public static final String TOPIC_INVENTORY_RESERVED = "inventory-reserved";
    public static final String TOPIC_INVENTORY_FAILED = "inventory-failed";
    public static final String TOPIC_PAYMENT_SUCCEEDED = "payment-succeeded";
    public static final String TOPIC_PAYMENT_FAILED = "payment-failed";

    public static final String GROUP_ORDER = "order-service-group";
    public static final String GROUP_INVENTORY = "inventory-service-group";
    public static final String GROUP_PAYMENT = "payment-service-group";
}
