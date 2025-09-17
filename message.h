#ifndef MESSAGE_H
#define MESSAGE_H

#include <cstdint>
#include <string>
#include <chrono>
#include <cstring>

namespace hft {

// Message types for high frequency trading
enum class MessageType : uint8_t {
    ORDER_REQUEST = 1,
    ORDER_RESPONSE = 2,
    ORDER_CANCEL = 3,
    ORDER_CANCEL_RESPONSE = 4,
    MARKET_DATA = 5,
    HEARTBEAT = 6,
    ERROR = 7,
    LOGIN = 8,
    LOGIN_RESPONSE = 9
};

// Order side
enum class OrderSide : uint8_t {
    BUY = 1,
    SELL = 2
};

// Order type
enum class OrderType : uint8_t {
    MARKET = 1,
    LIMIT = 2,
    STOP = 3,
    IOC = 4  // Immediate or Cancel
};

// Order status
enum class OrderStatus : uint8_t {
    PENDING = 1,
    FILLED = 2,
    PARTIALLY_FILLED = 3,
    CANCELLED = 4,
    REJECTED = 5,
    EXPIRED = 6
};

// Base message header - optimized for high frequency
struct MessageHeader {
    uint32_t message_length;    // Total message length
    uint8_t message_type;       // MessageType enum value
    uint64_t timestamp;         // Microseconds since epoch
    uint32_t sequence_number;   // Sequence number
    uint32_t checksum;          // CRC32 checksum
    
    MessageHeader() : message_length(0), message_type(0), timestamp(0), sequence_number(0), checksum(0) {}
    
    MessageHeader(MessageType type, uint32_t seq) 
        : message_length(0), message_type(static_cast<uint8_t>(type)), 
          timestamp(getCurrentTimestamp()), sequence_number(seq), checksum(0) {}
    
    static uint64_t getCurrentTimestamp() {
        auto now = std::chrono::high_resolution_clock::now();
        return std::chrono::duration_cast<std::chrono::microseconds>(now.time_since_epoch()).count();
    }
    
    uint32_t calculateChecksum() const {
        uint32_t crc = 0xFFFFFFFF;
        const uint8_t* data = reinterpret_cast<const uint8_t*>(this);
        for (size_t i = 0; i < sizeof(MessageHeader) - sizeof(checksum); ++i) {
            crc ^= data[i];
            for (int j = 0; j < 8; ++j) {
                if (crc & 1) {
                    crc = (crc >> 1) ^ 0xEDB88320;
                } else {
                    crc >>= 1;
                }
            }
        }
        return ~crc;
    }
    
    void updateChecksum() {
        checksum = calculateChecksum();
    }
    
    bool isValid() const {
        return checksum == calculateChecksum();
    }
} __attribute__((packed));

// Order request - optimized for speed
struct OrderRequest {
    MessageHeader header;
    char symbol[12];            // Trading symbol (padded to 12 bytes)
    uint8_t side;               // OrderSide
    uint8_t order_type;         // OrderType
    uint64_t quantity;          // Quantity
    uint64_t price;             // Price in basis points (1/10000)
    uint32_t client_order_id;   // Client order ID
    char trader_id[16];         // Trader ID (padded to 16 bytes)
    
    OrderRequest() {
        memset(symbol, 0, sizeof(symbol));
        memset(trader_id, 0, sizeof(trader_id));
        header = MessageHeader(MessageType::ORDER_REQUEST, 0);
    }
    
    void setSymbol(const std::string& sym) {
        strncpy(symbol, sym.c_str(), sizeof(symbol) - 1);
        symbol[sizeof(symbol) - 1] = '\0';
    }
    
    void setTraderId(const std::string& trader) {
        strncpy(trader_id, trader.c_str(), sizeof(trader_id) - 1);
        trader_id[sizeof(trader_id) - 1] = '\0';
    }
} __attribute__((packed));

// Order response
struct OrderResponse {
    MessageHeader header;
    uint32_t client_order_id;
    uint32_t server_order_id;
    uint8_t status;
    uint64_t filled_quantity;
    uint64_t remaining_quantity;
    uint64_t average_price;
    char error_message[64];
    
    OrderResponse() {
        memset(error_message, 0, sizeof(error_message));
        header = MessageHeader(MessageType::ORDER_RESPONSE, 0);
    }
    
    void setErrorMessage(const std::string& msg) {
        strncpy(error_message, msg.c_str(), sizeof(error_message) - 1);
        error_message[sizeof(error_message) - 1] = '\0';
    }
} __attribute__((packed));

// Market data - optimized for frequent updates
struct MarketData {
    MessageHeader header;
    char symbol[12];
    uint64_t bid_price;
    uint64_t ask_price;
    uint64_t bid_quantity;
    uint64_t ask_quantity;
    uint64_t last_price;
    uint64_t volume;
    uint32_t trade_count;
    
    MarketData() {
        memset(symbol, 0, sizeof(symbol));
        header = MessageHeader(MessageType::MARKET_DATA, 0);
    }
    
    void setSymbol(const std::string& sym) {
        strncpy(symbol, sym.c_str(), sizeof(symbol) - 1);
        symbol[sizeof(symbol) - 1] = '\0';
    }
} __attribute__((packed));

// Heartbeat - minimal size
struct Heartbeat {
    MessageHeader header;
    uint64_t server_time;
    
    Heartbeat() {
        header = MessageHeader(MessageType::HEARTBEAT, 0);
        server_time = MessageHeader::getCurrentTimestamp();
    }
} __attribute__((packed));

// Login request
struct LoginRequest {
    MessageHeader header;
    char username[32];
    char password[32];
    
    LoginRequest() {
        memset(username, 0, sizeof(username));
        memset(password, 0, sizeof(password));
        header = MessageHeader(MessageType::LOGIN, 0);
    }
    
    void setCredentials(const std::string& user, const std::string& pass) {
        strncpy(username, user.c_str(), sizeof(username) - 1);
        strncpy(password, pass.c_str(), sizeof(password) - 1);
        username[sizeof(username) - 1] = '\0';
        password[sizeof(password) - 1] = '\0';
    }
} __attribute__((packed));

// Login response
struct LoginResponse {
    MessageHeader header;
    uint8_t success;
    char session_id[32];
    char error_message[64];
    
    LoginResponse() {
        memset(session_id, 0, sizeof(session_id));
        memset(error_message, 0, sizeof(error_message));
        header = MessageHeader(MessageType::LOGIN_RESPONSE, 0);
    }
    
    void setSessionId(const std::string& session) {
        strncpy(session_id, session.c_str(), sizeof(session_id) - 1);
        session_id[sizeof(session_id) - 1] = '\0';
    }
    
    void setErrorMessage(const std::string& msg) {
        strncpy(error_message, msg.c_str(), sizeof(error_message) - 1);
        error_message[sizeof(error_message) - 1] = '\0';
    }
} __attribute__((packed));

// High performance message serializer
class MessageSerializer {
public:
    // Serialize with minimal copying
    static bool serialize(const MessageHeader& header, char* buffer, size_t buffer_size) {
        if (buffer_size < sizeof(MessageHeader)) return false;
        memcpy(buffer, &header, sizeof(MessageHeader));
        return true;
    }
    
    static bool deserialize(const char* buffer, size_t buffer_size, MessageHeader& header) {
        if (buffer_size < sizeof(MessageHeader)) return false;
        memcpy(&header, buffer, sizeof(MessageHeader));
        return header.isValid();
    }
    
    // Order request serialization
    static bool serialize(const OrderRequest& order, char* buffer, size_t buffer_size) {
        if (buffer_size < sizeof(OrderRequest)) return false;
        OrderRequest temp = order;
        temp.header.message_length = sizeof(OrderRequest);
        temp.header.updateChecksum();
        memcpy(buffer, &temp, sizeof(OrderRequest));
        return true;
    }
    
    static bool deserialize(const char* buffer, size_t buffer_size, OrderRequest& order) {
        if (buffer_size < sizeof(OrderRequest)) return false;
        memcpy(&order, buffer, sizeof(OrderRequest));
        return order.header.isValid();
    }
    
    // Order response serialization
    static bool serialize(const OrderResponse& response, char* buffer, size_t buffer_size) {
        if (buffer_size < sizeof(OrderResponse)) return false;
        OrderResponse temp = response;
        temp.header.message_length = sizeof(OrderResponse);
        temp.header.updateChecksum();
        memcpy(buffer, &temp, sizeof(OrderResponse));
        return true;
    }
    
    static bool deserialize(const char* buffer, size_t buffer_size, OrderResponse& response) {
        if (buffer_size < sizeof(OrderResponse)) return false;
        memcpy(&response, buffer, sizeof(OrderResponse));
        return response.header.isValid();
    }
    
    // Market data serialization
    static bool serialize(const MarketData& data, char* buffer, size_t buffer_size) {
        if (buffer_size < sizeof(MarketData)) return false;
        MarketData temp = data;
        temp.header.message_length = sizeof(MarketData);
        temp.header.updateChecksum();
        memcpy(buffer, &temp, sizeof(MarketData));
        return true;
    }
    
    static bool deserialize(const char* buffer, size_t buffer_size, MarketData& data) {
        if (buffer_size < sizeof(MarketData)) return false;
        memcpy(&data, buffer, sizeof(MarketData));
        return data.header.isValid();
    }
    
    // Heartbeat serialization
    static bool serialize(const Heartbeat& heartbeat, char* buffer, size_t buffer_size) {
        if (buffer_size < sizeof(Heartbeat)) return false;
        Heartbeat temp = heartbeat;
        temp.header.message_length = sizeof(Heartbeat);
        temp.header.updateChecksum();
        memcpy(buffer, &temp, sizeof(Heartbeat));
        return true;
    }
    
    static bool deserialize(const char* buffer, size_t buffer_size, Heartbeat& heartbeat) {
        if (buffer_size < sizeof(Heartbeat)) return false;
        memcpy(&heartbeat, buffer, sizeof(Heartbeat));
        return heartbeat.header.isValid();
    }
    
    // Login request serialization
    static bool serialize(const LoginRequest& login, char* buffer, size_t buffer_size) {
        if (buffer_size < sizeof(LoginRequest)) return false;
        LoginRequest temp = login;
        temp.header.message_length = sizeof(LoginRequest);
        temp.header.updateChecksum();
        memcpy(buffer, &temp, sizeof(LoginRequest));
        return true;
    }
    
    static bool deserialize(const char* buffer, size_t buffer_size, LoginRequest& login) {
        if (buffer_size < sizeof(LoginRequest)) return false;
        memcpy(&login, buffer, sizeof(LoginRequest));
        return login.header.isValid();
    }
    
    // Login response serialization
    static bool serialize(const LoginResponse& response, char* buffer, size_t buffer_size) {
        if (buffer_size < sizeof(LoginResponse)) return false;
        LoginResponse temp = response;
        temp.header.message_length = sizeof(LoginResponse);
        temp.header.updateChecksum();
        memcpy(buffer, &temp, sizeof(LoginResponse));
        return true;
    }
    
    static bool deserialize(const char* buffer, size_t buffer_size, LoginResponse& response) {
        if (buffer_size < sizeof(LoginResponse)) return false;
        memcpy(&response, buffer, sizeof(LoginResponse));
        return response.header.isValid();
    }
};

} // namespace hft

#endif // MESSAGE_H