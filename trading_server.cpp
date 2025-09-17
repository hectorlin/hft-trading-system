#include "message.h"
#include <iostream>
#include <thread>
#include <vector>
#include <map>
#include <mutex>
#include <atomic>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <cstring>
#include <algorithm>

namespace trading {

class TradingServer {
private:
    int server_socket_;
    int port_;
    std::atomic<bool> running_;
    std::atomic<uint32_t> sequence_number_;
    std::atomic<uint32_t> order_id_counter_;
    
    // Order book simulation
    struct Order {
        uint32_t client_order_id;
        uint32_t server_order_id;
        std::string symbol;
        OrderSide side;
        OrderType type;
        uint64_t quantity;
        uint64_t price;
        std::string trader_id;
        OrderStatus status;
        uint64_t filled_quantity;
        uint64_t remaining_quantity;
        uint64_t average_price;
    };
    
    std::map<uint32_t, Order> orders_;
    std::mutex orders_mutex_;
    
    // Market data simulation
    struct MarketDataEntry {
        std::string symbol;
        uint64_t bid_price;
        uint64_t ask_price;
        uint64_t bid_quantity;
        uint64_t ask_quantity;
        uint64_t last_price;
        uint64_t volume;
    };
    
    std::map<std::string, MarketDataEntry> market_data_;
    std::mutex market_data_mutex_;

public:
    TradingServer(int port = 8888) : port_(port), running_(false), sequence_number_(0), order_id_counter_(0) {
        server_socket_ = -1;
    }
    
    ~TradingServer() {
        stop();
    }
    
    bool start() {
        // Create socket
        server_socket_ = socket(AF_INET, SOCK_STREAM, 0);
        if (server_socket_ < 0) {
            std::cerr << "Error creating socket" << std::endl;
            return false;
        }
        
        // Set socket options for high performance
        int opt = 1;
        if (setsockopt(server_socket_, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) < 0) {
            std::cerr << "Error setting socket options" << std::endl;
            close(server_socket_);
            return false;
        }
        
        // Bind socket
        struct sockaddr_in server_addr;
        server_addr.sin_family = AF_INET;
        server_addr.sin_addr.s_addr = INADDR_ANY;
        server_addr.sin_port = htons(port_);
        
        if (bind(server_socket_, (struct sockaddr*)&server_addr, sizeof(server_addr)) < 0) {
            std::cerr << "Error binding socket to port " << port_ << std::endl;
            close(server_socket_);
            return false;
        }
        
        // Listen for connections
        if (listen(server_socket_, 10) < 0) {
            std::cerr << "Error listening on socket" << std::endl;
            close(server_socket_);
            return false;
        }
        
        running_ = true;
        std::cout << "Trading server started on port " << port_ << std::endl;
        
        // Start market data simulation thread
        std::thread market_data_thread(&TradingServer::marketDataSimulation, this);
        market_data_thread.detach();
        
        // Start accepting connections
        std::thread accept_thread(&TradingServer::acceptConnections, this);
        accept_thread.detach();
        
        return true;
    }
    
    void stop() {
        running_ = false;
        if (server_socket_ >= 0) {
            close(server_socket_);
            server_socket_ = -1;
        }
        std::cout << "Trading server stopped" << std::endl;
    }
    
private:
    void acceptConnections() {
        while (running_) {
            struct sockaddr_in client_addr;
            socklen_t client_len = sizeof(client_addr);
            
            int client_socket = accept(server_socket_, (struct sockaddr*)&client_addr, &client_len);
            if (client_socket < 0) {
                if (running_) {
                    std::cerr << "Error accepting connection" << std::endl;
                }
                continue;
            }
            
            std::cout << "New client connected from " << inet_ntoa(client_addr.sin_addr) << std::endl;
            
            // Handle client in separate thread
            std::thread client_thread(&TradingServer::handleClient, this, client_socket);
            client_thread.detach();
        }
    }
    
    void handleClient(int client_socket) {
        char buffer[4096];
        
        while (running_) {
            // Read message header first
            ssize_t bytes_read = recv(client_socket, buffer, sizeof(MessageHeader), MSG_WAITALL);
            if (bytes_read <= 0) {
                break;
            }
            
            MessageHeader header;
            if (!MessageSerializer::deserialize(buffer, bytes_read, header)) {
                std::cerr << "Invalid message header received" << std::endl;
                break;
            }
            
            // Read remaining message data
            if (header.message_length > sizeof(MessageHeader)) {
                bytes_read = recv(client_socket, buffer + sizeof(MessageHeader), 
                                header.message_length - sizeof(MessageHeader), MSG_WAITALL);
                if (bytes_read <= 0) {
                    break;
                }
            }
            
            // Process message based on type
            MessageType msg_type = static_cast<MessageType>(header.message_type);
            switch (msg_type) {
                case MessageType::ORDER_REQUEST:
                    processOrderRequest(client_socket, buffer, header.message_length);
                    break;
                case MessageType::ORDER_CANCEL:
                    processOrderCancel(client_socket, buffer, header.message_length);
                    break;
                case MessageType::HEARTBEAT:
                    processHeartbeat(client_socket);
                    break;
                default:
                    std::cerr << "Unknown message type: " << static_cast<int>(msg_type) << std::endl;
                    break;
            }
        }
        
        close(client_socket);
        std::cout << "Client disconnected" << std::endl;
    }
    
    void processOrderRequest(int client_socket, const char* buffer, size_t length) {
        OrderRequest order;
        if (!MessageSerializer::deserialize(buffer, length, order)) {
            sendErrorResponse(client_socket, "Invalid order request format");
            return;
        }
        
        // Create server order
        Order server_order;
        server_order.client_order_id = order.client_order_id;
        server_order.server_order_id = ++order_id_counter_;
        server_order.symbol = std::string(order.symbol);
        server_order.side = static_cast<OrderSide>(order.side);
        server_order.type = static_cast<OrderType>(order.type);
        server_order.quantity = order.quantity;
        server_order.price = order.price;
        server_order.trader_id = std::string(order.trader_id);
        server_order.status = OrderStatus::PENDING;
        server_order.filled_quantity = 0;
        server_order.remaining_quantity = order.quantity;
        server_order.average_price = 0;
        
        // Simple order matching simulation
        bool filled = false;
        if (order.order_type == static_cast<uint8_t>(OrderType::MARKET)) {
            // Market order - fill immediately at current market price
            std::lock_guard<std::mutex> lock(market_data_mutex_);
            auto it = market_data_.find(server_order.symbol);
            if (it != market_data_.end()) {
                uint64_t fill_price = (server_order.side == OrderSide::BUY) ? 
                                     it->second.ask_price : it->second.bid_price;
                server_order.status = OrderStatus::FILLED;
                server_order.filled_quantity = order.quantity;
                server_order.remaining_quantity = 0;
                server_order.average_price = fill_price;
                filled = true;
            }
        } else if (order.order_type == static_cast<uint8_t>(OrderType::LIMIT)) {
            // Limit order - add to order book
            server_order.status = OrderStatus::PENDING;
        }
        
        // Store order
        {
            std::lock_guard<std::mutex> lock(orders_mutex_);
            orders_[server_order.server_order_id] = server_order;
        }
        
        // Send response
        OrderResponse response;
        response.header = MessageHeader(MessageType::ORDER_RESPONSE, ++sequence_number_);
        response.client_order_id = order.client_order_id;
        response.server_order_id = server_order.server_order_id;
        response.status = static_cast<uint8_t>(server_order.status);
        response.filled_quantity = server_order.filled_quantity;
        response.remaining_quantity = server_order.remaining_quantity;
        response.average_price = server_order.average_price;
        
        char response_buffer[sizeof(OrderResponse)];
        if (MessageSerializer::serialize(response, response_buffer, sizeof(response_buffer))) {
            send(client_socket, response_buffer, sizeof(response_buffer), 0);
        }
        
        std::cout << "Processed order: " << server_order.symbol 
                  << " " << (server_order.side == OrderSide::BUY ? "BUY" : "SELL")
                  << " " << server_order.quantity << " @ " << server_order.price
                  << " Status: " << (filled ? "FILLED" : "PENDING") << std::endl;
    }
    
    void processOrderCancel(int client_socket, const char* buffer, size_t length) {
        OrderCancel cancel;
        if (!MessageSerializer::deserialize(buffer, length, cancel)) {
            sendErrorResponse(client_socket, "Invalid cancel request format");
            return;
        }
        
        bool found = false;
        OrderStatus new_status = OrderStatus::CANCELLED;
        
        {
            std::lock_guard<std::mutex> lock(orders_mutex_);
            auto it = orders_.find(cancel.server_order_id);
            if (it != orders_.end()) {
                it->second.status = OrderStatus::CANCELLED;
                it->second.remaining_quantity = 0;
                found = true;
            }
        }
        
        // Send cancel response
        OrderResponse response;
        response.header = MessageHeader(MessageType::ORDER_CANCEL_RESPONSE, ++sequence_number_);
        response.client_order_id = cancel.client_order_id;
        response.server_order_id = cancel.server_order_id;
        response.status = static_cast<uint8_t>(found ? OrderStatus::CANCELLED : OrderStatus::REJECTED);
        response.filled_quantity = 0;
        response.remaining_quantity = 0;
        response.average_price = 0;
        
        if (!found) {
            response.setErrorMessage("Order not found");
        }
        
        char response_buffer[sizeof(OrderResponse)];
        if (MessageSerializer::serialize(response, response_buffer, sizeof(response_buffer))) {
            send(client_socket, response_buffer, sizeof(response_buffer), 0);
        }
        
        std::cout << "Processed cancel for order " << cancel.server_order_id 
                  << " Result: " << (found ? "CANCELLED" : "NOT FOUND") << std::endl;
    }
    
    void processHeartbeat(int client_socket) {
        Heartbeat heartbeat;
        char response_buffer[sizeof(Heartbeat)];
        if (MessageSerializer::serialize(heartbeat, response_buffer, sizeof(response_buffer))) {
            send(client_socket, response_buffer, sizeof(response_buffer), 0);
        }
    }
    
    void sendErrorResponse(int client_socket, const std::string& error_msg) {
        ErrorMessage error;
        error.header = MessageHeader(MessageType::ERROR, ++sequence_number_);
        error.error_code = 1;
        error.setErrorMessage(error_msg);
        
        char response_buffer[sizeof(ErrorMessage)];
        if (MessageSerializer::serialize(error, response_buffer, sizeof(response_buffer))) {
            send(client_socket, response_buffer, sizeof(response_buffer), 0);
        }
    }
    
    void marketDataSimulation() {
        // Initialize some sample market data
        {
            std::lock_guard<std::mutex> lock(market_data_mutex_);
            market_data_["AAPL"] = {"AAPL", 15000, 15001, 1000, 1000, 15000, 1000000};
            market_data_["GOOGL"] = {"GOOGL", 280000, 280100, 500, 500, 280000, 500000};
            market_data_["MSFT"] = {"MSFT", 35000, 35001, 2000, 2000, 35000, 2000000};
        }
        
        while (running_) {
            std::this_thread::sleep_for(std::chrono::milliseconds(100)); // Update every 100ms
            
            // Simulate market data changes
            std::lock_guard<std::mutex> lock(market_data_mutex_);
            for (auto& pair : market_data_) {
                auto& data = pair.second;
                // Random price movement simulation
                int price_change = (rand() % 21) - 10; // -10 to +10 cents
                data.bid_price += price_change;
                data.ask_price = data.bid_price + 1;
                data.last_price = data.bid_price;
                data.volume += rand() % 1000;
            }
        }
    }
};

} // namespace trading

// Main function for server
int main() {
    trading::TradingServer server(8888);
    
    if (!server.start()) {
        std::cerr << "Failed to start trading server" << std::endl;
        return 1;
    }
    
    std::cout << "Trading server is running. Press Enter to stop..." << std::endl;
    std::cin.get();
    
    server.stop();
    return 0;
}
