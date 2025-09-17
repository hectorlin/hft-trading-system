#include "message.h"
#include <iostream>
#include <thread>
#include <atomic>
#include <chrono>
#include <random>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <fcntl.h>
#include <cstring>
#include <vector>
#include <queue>
#include <mutex>
#include <condition_variable>
#include <map>

namespace hft {

class HFTClient {
private:
    int socket_fd_;
    std::string server_ip_;
    int server_port_;
    std::atomic<bool> connected_;
    std::atomic<bool> authenticated_;
    std::atomic<uint32_t> client_order_id_;
    std::atomic<uint64_t> messages_sent_;
    std::atomic<uint64_t> messages_received_;
    std::atomic<uint64_t> total_latency_;
    
    // Order tracking
    struct OrderInfo {
        uint32_t client_order_id;
        uint32_t server_order_id;
        std::string symbol;
        OrderSide side;
        uint64_t quantity;
        uint64_t price;
        OrderStatus status;
        uint64_t filled_quantity;
        uint64_t average_price;
        uint64_t timestamp;
    };
    
    std::map<uint32_t, OrderInfo> orders_;
    std::mutex orders_mutex_;
    
    // Market data
    std::map<std::string, MarketData> market_data_;
    std::mutex market_data_mutex_;
    
    // Message handling
    std::queue<std::vector<char>> incoming_messages_;
    std::mutex message_mutex_;
    std::condition_variable message_cv_;
    std::thread message_thread_;
    
    // Statistics
    std::atomic<uint64_t> orders_sent_;
    std::atomic<uint64_t> orders_filled_;
    std::atomic<uint64_t> orders_rejected_;
    std::atomic<uint64_t> total_volume_;

public:
    HFTClient(const std::string& server_ip = "127.0.0.1", int server_port = 8888) 
        : socket_fd_(-1), server_ip_(server_ip), server_port_(server_port), 
          connected_(false), authenticated_(false), client_order_id_(0),
          messages_sent_(0), messages_received_(0), total_latency_(0),
          orders_sent_(0), orders_filled_(0), orders_rejected_(0), total_volume_(0) {}
    
    ~HFTClient() {
        disconnect();
    }
    
    bool connect() {
        // Create socket
        socket_fd_ = socket(AF_INET, SOCK_STREAM, 0);
        if (socket_fd_ < 0) {
            std::cerr << "Error creating socket" << std::endl;
            return false;
        }
        
        // Set socket to non-blocking
        if (fcntl(socket_fd_, F_SETFL, O_NONBLOCK) < 0) {
            std::cerr << "Error setting socket to non-blocking" << std::endl;
            close(socket_fd_);
            return false;
        }
        
        // Connect to server
        struct sockaddr_in server_addr;
        server_addr.sin_family = AF_INET;
        server_addr.sin_port = htons(server_port_);
        if (inet_pton(AF_INET, server_ip_.c_str(), &server_addr.sin_addr) <= 0) {
            std::cerr << "Invalid server IP address" << std::endl;
            close(socket_fd_);
            return false;
        }
        
        int result = ::connect(socket_fd_, (struct sockaddr*)&server_addr, sizeof(server_addr));
        if (result < 0) {
            if (errno != EINPROGRESS) {
                std::cerr << "Error connecting to server" << std::endl;
                close(socket_fd_);
                return false;
            }
        }
        
        // Wait for connection to complete
        fd_set write_fds;
        FD_ZERO(&write_fds);
        FD_SET(socket_fd_, &write_fds);
        
        struct timeval timeout;
        timeout.tv_sec = 5;
        timeout.tv_usec = 0;
        
        int select_result = select(socket_fd_ + 1, nullptr, &write_fds, nullptr, &timeout);
        if (select_result <= 0) {
            std::cerr << "Connection timeout" << std::endl;
            close(socket_fd_);
            return false;
        }
        
        int error = 0;
        socklen_t len = sizeof(error);
        if (getsockopt(socket_fd_, SOL_SOCKET, SO_ERROR, &error, &len) < 0 || error != 0) {
            std::cerr << "Connection failed" << std::endl;
            close(socket_fd_);
            return false;
        }
        
        connected_ = true;
        
        // Start message handling thread
        message_thread_ = std::thread(&HFTClient::messageHandler, this);
        
        std::cout << "Connected to HFT server at " << server_ip_ << ":" << server_port_ << std::endl;
        return true;
    }
    
    void disconnect() {
        connected_ = false;
        authenticated_ = false;
        
        if (message_thread_.joinable()) {
            message_cv_.notify_all();
            message_thread_.join();
        }
        
        if (socket_fd_ >= 0) {
            close(socket_fd_);
            socket_fd_ = -1;
        }
        
        std::cout << "Disconnected from HFT server" << std::endl;
    }
    
    bool login(const std::string& username = "trader", const std::string& password = "password") {
        if (!connected_) {
            std::cerr << "Not connected to server" << std::endl;
            return false;
        }
        
        LoginRequest login_req;
        login_req.setCredentials(username, password);
        login_req.header = MessageHeader(MessageType::LOGIN, ++client_order_id_);
        
        if (!sendMessage(login_req)) {
            return false;
        }
        
        // Wait for login response
        auto start_time = std::chrono::high_resolution_clock::now();
        while (std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::high_resolution_clock::now() - start_time).count() < 5000) {
            
            std::unique_lock<std::mutex> lock(message_mutex_);
            if (message_cv_.wait_for(lock, std::chrono::milliseconds(100), 
                                   [this] { return !incoming_messages_.empty(); })) {
                
                auto message = incoming_messages_.front();
                incoming_messages_.pop();
                lock.unlock();
                
                MessageHeader header;
                if (MessageSerializer::deserialize(message.data(), sizeof(MessageHeader), header)) {
                    if (static_cast<MessageType>(header.message_type) == MessageType::LOGIN_RESPONSE) {
                        LoginResponse response;
                        if (MessageSerializer::deserialize(message.data(), message.size(), response)) {
                            if (response.success) {
                                authenticated_ = true;
                                std::cout << "Login successful. Session ID: " << response.session_id << std::endl;
                                return true;
                            } else {
                                std::cerr << "Login failed: " << response.error_message << std::endl;
                                return false;
                            }
                        }
                    }
                }
            }
        }
        
        std::cerr << "Login timeout" << std::endl;
        return false;
    }
    
    uint32_t sendOrder(const std::string& symbol, OrderSide side, OrderType type, 
                      uint64_t quantity, uint64_t price = 0) {
        if (!authenticated_) {
            std::cerr << "Not authenticated" << std::endl;
            return 0;
        }
        
        OrderRequest order;
        order.setSymbol(symbol);
        order.setTraderId("trader");
        order.side = static_cast<uint8_t>(side);
        order.order_type = static_cast<uint8_t>(type);
        order.quantity = quantity;
        order.price = price;
        order.client_order_id = ++client_order_id_;
        order.header = MessageHeader(MessageType::ORDER_REQUEST, client_order_id_);
        
        if (!sendMessage(order)) {
            return 0;
        }
        
        // Track order
        {
            std::lock_guard<std::mutex> lock(orders_mutex_);
            orders_[order.client_order_id] = {
                order.client_order_id, 0, symbol, side, quantity, price,
                OrderStatus::PENDING, 0, 0, MessageHeader::getCurrentTimestamp()
            };
        }
        
        orders_sent_++;
        
        std::cout << "Order sent: " << symbol << " " 
                  << (side == OrderSide::BUY ? "BUY" : "SELL") << " "
                  << quantity << " @ " << price << std::endl;
        
        return order.client_order_id;
    }
    
    void sendHeartbeat() {
        if (!connected_) return;
        
        Heartbeat heartbeat;
        heartbeat.header = MessageHeader(MessageType::HEARTBEAT, ++client_order_id_);
        sendMessage(heartbeat);
    }
    
    void startHeartbeat() {
        std::thread heartbeat_thread([this]() {
            while (connected_) {
                sendHeartbeat();
                std::this_thread::sleep_for(std::chrono::seconds(1));
            }
        });
        heartbeat_thread.detach();
    }
    
    void startMarketDataSubscription() {
        std::thread market_thread([this]() {
            while (connected_) {
                // In a real implementation, this would subscribe to market data
                // For now, we'll just print current market data
                {
                    std::lock_guard<std::mutex> lock(market_data_mutex_);
                    for (const auto& pair : market_data_) {
                        const auto& data = pair.second;
                        std::cout << "Market Data - " << data.symbol 
                                  << " Bid: " << data.bid_price 
                                  << " Ask: " << data.ask_price 
                                  << " Last: " << data.last_price << std::endl;
                    }
                }
                std::this_thread::sleep_for(std::chrono::milliseconds(1000));
            }
        });
        market_thread.detach();
    }
    
    void startOrderSimulation() {
        std::thread order_thread([this]() {
            std::random_device rd;
            std::mt19937 gen(rd());
            std::uniform_int_distribution<> side_dist(1, 2);
            std::uniform_int_distribution<> quantity_dist(100, 10000);
            std::uniform_int_distribution<> price_dist(1500000, 1600000);
            std::vector<std::string> symbols = {"AAPL", "GOOGL", "MSFT", "TSLA", "AMZN"};
            std::uniform_int_distribution<> symbol_dist(0, symbols.size() - 1);
            
            while (connected_ && authenticated_) {
                std::string symbol = symbols[symbol_dist(gen)];
                OrderSide side = static_cast<OrderSide>(side_dist(gen));
                uint64_t quantity = quantity_dist(gen);
                uint64_t price = price_dist(gen);
                
                sendOrder(symbol, side, OrderType::LIMIT, quantity, price);
                
                std::this_thread::sleep_for(std::chrono::milliseconds(100)); // 10 orders per second
            }
        });
        order_thread.detach();
    }
    
    void printStatistics() {
        std::cout << "\n=== HFT Client Statistics ===" << std::endl;
        std::cout << "Messages sent: " << messages_sent_.load() << std::endl;
        std::cout << "Messages received: " << messages_received_.load() << std::endl;
        std::cout << "Orders sent: " << orders_sent_.load() << std::endl;
        std::cout << "Orders filled: " << orders_filled_.load() << std::endl;
        std::cout << "Orders rejected: " << orders_rejected_.load() << std::endl;
        std::cout << "Fill rate: " << (orders_sent_.load() > 0 ? 
                  (double)orders_filled_.load() / orders_sent_.load() * 100.0 : 0.0) << "%" << std::endl;
        std::cout << "Total volume: " << total_volume_.load() << std::endl;
        
        uint64_t latency = total_latency_.load();
        uint64_t messages = messages_received_.load();
        double avg_latency = messages > 0 ? (double)latency / messages : 0.0;
        std::cout << "Average latency: " << avg_latency << " microseconds" << std::endl;
        std::cout << "=============================" << std::endl;
    }

private:
    template<typename T>
    bool sendMessage(const T& message) {
        if (!connected_) return false;
        
        char buffer[sizeof(T)];
        if (!MessageSerializer::serialize(message, buffer, sizeof(buffer))) {
            return false;
        }
        
        ssize_t bytes_sent = send(socket_fd_, buffer, sizeof(buffer), MSG_NOSIGNAL);
        if (bytes_sent < 0) {
            std::cerr << "Error sending message" << std::endl;
            return false;
        }
        
        messages_sent_++;
        return true;
    }
    
    void messageHandler() {
        char buffer[4096];
        
        while (connected_) {
            ssize_t bytes_received = recv(socket_fd_, buffer, sizeof(buffer), 0);
            if (bytes_received > 0) {
                uint64_t start_time = MessageHeader::getCurrentTimestamp();
                
                {
                    std::lock_guard<std::mutex> lock(message_mutex_);
                    incoming_messages_.emplace(buffer, buffer + bytes_received);
                }
                message_cv_.notify_one();
                
                messages_received_++;
                
                // Process message
                processIncomingMessage(std::vector<char>(buffer, buffer + bytes_received));
                
                uint64_t end_time = MessageHeader::getCurrentTimestamp();
                total_latency_ += (end_time - start_time);
                
            } else if (bytes_received == 0) {
                std::cout << "Server disconnected" << std::endl;
                connected_ = false;
                break;
            } else if (errno != EAGAIN && errno != EWOULDBLOCK) {
                std::cerr << "Error receiving message" << std::endl;
                connected_ = false;
                break;
            } else {
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
        }
    }
    
    void processIncomingMessage(const std::vector<char>& data) {
        if (data.size() < sizeof(MessageHeader)) return;
        
        MessageHeader header;
        if (!MessageSerializer::deserialize(data.data(), sizeof(MessageHeader), header)) {
            return;
        }
        
        MessageType msg_type = static_cast<MessageType>(header.message_type);
        switch (msg_type) {
            case MessageType::ORDER_RESPONSE:
                processOrderResponse(data);
                break;
            case MessageType::MARKET_DATA:
                processMarketData(data);
                break;
            case MessageType::HEARTBEAT:
                // Heartbeat received
                break;
            default:
                break;
        }
    }
    
    void processOrderResponse(const std::vector<char>& data) {
        OrderResponse response;
        if (!MessageSerializer::deserialize(data.data(), data.size(), response)) {
            return;
        }
        
        {
            std::lock_guard<std::mutex> lock(orders_mutex_);
            auto it = orders_.find(response.client_order_id);
            if (it != orders_.end()) {
                it->second.server_order_id = response.server_order_id;
                it->second.status = static_cast<OrderStatus>(response.status);
                it->second.filled_quantity = response.filled_quantity;
                it->second.average_price = response.average_price;
                
                if (it->second.status == OrderStatus::FILLED) {
                    orders_filled_++;
                    total_volume_ += it->second.filled_quantity;
                } else if (it->second.status == OrderStatus::REJECTED) {
                    orders_rejected_++;
                }
                
                std::cout << "Order response: ID=" << response.client_order_id 
                          << " Status=" << static_cast<int>(it->second.status)
                          << " Filled=" << response.filled_quantity 
                          << " Price=" << response.average_price << std::endl;
            }
        }
    }
    
    void processMarketData(const std::vector<char>& data) {
        MarketData market_data;
        if (!MessageSerializer::deserialize(data.data(), data.size(), market_data)) {
            return;
        }
        
        {
            std::lock_guard<std::mutex> lock(market_data_mutex_);
            market_data_[market_data.symbol] = market_data;
        }
    }
};

} // namespace hft

// Main function for client
int main(int argc, char* argv[]) {
    std::string server_ip = "127.0.0.1";
    int server_port = 8888;
    
    if (argc >= 2) {
        server_ip = argv[1];
    }
    if (argc >= 3) {
        server_port = std::atoi(argv[2]);
    }
    
    hft::HFTClient client(server_ip, server_port);
    
    if (!client.connect()) {
        std::cerr << "Failed to connect to server" << std::endl;
        return 1;
    }
    
    if (!client.login()) {
        std::cerr << "Failed to login" << std::endl;
        client.disconnect();
        return 1;
    }
    
    std::cout << "HFT Client started. Press Enter to stop..." << std::endl;
    
    // Start background threads
    client.startHeartbeat();
    client.startMarketDataSubscription();
    client.startOrderSimulation();
    
    // Wait for user input
    std::cin.get();
    
    // Print statistics before disconnecting
    client.printStatistics();
    
    client.disconnect();
    return 0;
}
