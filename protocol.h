#ifndef PROTOCOL_H
#define PROTOCOL_H

#include <stdint.h>

#define byte unsigned char

#define PUBLISH 0
#define SUBSCRIBE 1
#define ACK 3
#define ERROR 4

// serialized in little-endian

typedef struct __attribute__((packed)) {
    uint8_t type;
    uint8_t topic_id;
    uint16_t checksum;
} Cooper_Hdr;

typedef struct __attribute__((packed)) {
    Cooper_Hdr hdr;
    // Only for PUBLISH types
    uint16_t payload_size;
    byte payload[];
} Cooper_Pkt;

#endif
