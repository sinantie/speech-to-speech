idf_component_register(
    SRCS "realtime_client.c"
    INCLUDE_DIRS "."
    REQUIRES esp_wifi esp_event esp_netif nvs_flash esp-tls esp_websocket_client mbedtls esp_driver_gpio esp_driver_i2s esp_driver_i2c
)
