#include "message.h"
#include <iostream>
#include <thread>
#include <vector>
#include <map>
#include <mutex>
#include <atomic>
#include <queue>
#include <condition_variable>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <fcntl.h>
#include <sys/epoll.h>
#include <cstring>
#include <algorithm>
#include <random>
#include <chrono>

namespace hft {

class HFTServer {
private:
    int server_socket_;
    int epoll_fd_;
    int port_;
    std::atomic<bool> running_;
    std::atomic<uint32_t> sequence_number_;
    std::atomic<uint32_t> order_id_counter_;
    std::atomic<uint64_t> message_count_;
    std::atomic<uint64_t> total_latency_;
    
    // High performance order book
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
        uint64_t timestamp;
    };
    
    std::map<uint32_t, Order> orders_;
    std::mutex orders_mutex_;
    
    // Market data
    struct MarketDataEntry {
        std::string symbol;
        uint64_t bid_price;
        uint64_t ask_price;
        uint64_t bid_quantity;
        uint64_t ask_quantity;
        uint64_t last_price;
        uint64_t volume;
        uint32_t trade_count;
        
        MarketDataEntry() = default;
        MarketDataEntry(const std::string& sym, uint64_t bid, uint64_t ask, 
                       uint64_t bid_qty, uint64_t ask_qty, uint64_t last, 
                       uint64_t vol, uint32_t count)
            : symbol(sym), bid_price(bid), ask_price(ask), bid_quantity(bid_qty),
              ask_quantity(ask_qty), last_price(last), volume(vol), trade_count(count) {}
    };
    
    std::map<std::string, MarketDataEntry> market_data_;
    std::mutex market_data_mutex_;
    
    // Client session management
    struct ClientSession {
        int socket_fd;
        std::string session_id;
        std::string trader_id;
        bool authenticated;
        uint64_t last_heartbeat;
        
        ClientSession() = default;
        ClientSession(int fd, const std::string& session, const std::string& trader, 
                     bool auth, uint64_t heartbeat)
            : socket_fd(fd), session_id(session), trader_id(trader), 
              authenticated(auth), last_heartbeat(heartbeat) {}
    };
    
    std::map<int, ClientSession> clients_;
    std::mutex clients_mutex_;
    
    // Message processing queue
    std::queue<std::pair<int, std::vector<char>>> message_queue_;
    std::mutex message_queue_mutex_;
    std::condition_variable message_queue_cv_;
    std::vector<std::thread> worker_threads_;
    
    // Statistics
    std::atomic<uint64_t> orders_processed_;
    std::atomic<uint64_t> orders_filled_;
    std::atomic<uint64_t> orders_cancelled_;
    std::atomic<uint64_t> total_volume_;

public:
    HFTServer(int port = 8888) : port_(port), running_(false), sequence_number_(0), 
                                order_id_counter_(0), message_count_(0), total_latency_(0),
                                orders_processed_(0), orders_filled_(0), orders_cancelled_(0), total_volume_(0) {
        server_socket_ = -1;
        epoll_fd_ = -1;
    }
    
    ~HFTServer() {
        stop();
    }
    
    bool start() {
        // Create server socket
        server_socket_ = socket(AF_INET, SOCK_STREAM, 0);
        if (server_socket_ < 0) {
            std::cerr << "Error creating socket" << std::endl;
            return false;
        }
        
        // Set socket options for high performance
        int opt = 1;
        if (setsockopt(server_socket_, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) < 0) {
            std::cerr << "Error setting SO_REUSEADDR" << std::endl;
            close(server_socket_);
            return false;
        }
        
        // Set socket to non-blocking
        if (fcntl(server_socket_, F_SETFL, O_NONBLOCK) < 0) {
            std::cerr << "Error setting socket to non-blocking" << std::endl;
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
        if (listen(server_socket_, 1024) < 0) {
            std::cerr << "Error listening on socket" << std::endl;
            close(server_socket_);
            return false;
        }
        
        // Create epoll instance
        epoll_fd_ = epoll_create1(EPOLL_CLOEXEC);
        if (epoll_fd_ < 0) {
            std::cerr << "Error creating epoll" << std::endl;
            close(server_socket_);
            return false;
        }
        
        // Add server socket to epoll
        struct epoll_event event;
        event.events = EPOLLIN;
        event.data.fd = server_socket_;
        if (epoll_ctl(epoll_fd_, EPOLL_CTL_ADD, server_socket_, &event) < 0) {
            std::cerr << "Error adding server socket to epoll" << std::endl;
            close(epoll_fd_);
            close(server_socket_);
            return false;
        }
        
        // Initialize market data
        initializeMarketData();
        
        running_ = true;
        
        // Start worker threads
        startWorkerThreads();
        
        // Start market data simulation
        std::thread market_thread(&HFTServer::marketDataSimulation, this);
        market_thread.detach();
        
        // Start statistics reporting
        std::thread stats_thread(&HFTServer::statisticsReporting, this);
        stats_thread.detach();
        
        std::cout << "HFT Server started on port " << port_ << std::endl;
        return true;
    }
    
    void stop() {
        running_ = false;
        
        if (epoll_fd_ >= 0) {
            close(epoll_fd_);
            epoll_fd_ = -1;
        }
        
        if (server_socket_ >= 0) {
            close(server_socket_);
            server_socket_ = -1;
        }
        
        // Wait for worker threads to finish
        for (auto& thread : worker_threads_) {
            if (thread.joinable()) {
                thread.join();
            }
        }
        
        std::cout << "HFT Server stopped" << std::endl;
    }
    
    void run() {
        const int MAX_EVENTS = 1000;
        struct epoll_event events[MAX_EVENTS];
        
        while (running_) {
            int num_events = epoll_wait(epoll_fd_, events, MAX_EVENTS, 1000);
            if (num_events < 0) {
                if (errno == EINTR) continue;
                std::cerr << "Error in epoll_wait" << std::endl;
                break;
            }
            
            for (int i = 0; i < num_events; ++i) {
                if (events[i].data.fd == server_socket_) {
                    handleNewConnection();
                } else {
                    handleClientMessage(events[i].data.fd);
                }
            }
        }
    }

private:
    void initializeMarketData() {
        std::lock_guard<std::mutex> lock(market_data_mutex_);
        market_data_["AAPL"] = {"AAPL", 1500000, 1500100, 10000, 10000, 1500000, 1000000, 0};
        market_data_["GOOGL"] = {"GOOGL", 28000000, 28001000, 5000, 5000, 28000000, 500000, 0};
        market_data_["MSFT"] = {"MSFT", 3500000, 3500100, 20000, 20000, 3500000, 2000000, 0};
        market_data_["TSLA"] = {"TSLA", 2500000, 2500100, 15000, 15000, 2500000, 1500000, 0};
        market_data_["AMZN"] = {"AMZN", 32000000, 32001000, 8000, 8000, 32000000, 800000, 0};
    }
    
    void startWorkerThreads() {
        int num_threads = std::thread::hardware_concurrency();
        if (num_threads == 0) num_threads = 4;
        
        for (int i = 0; i < num_threads; ++i) {
            worker_threads_.emplace_back(&HFTServer::messageWorker, this);
        }
    }
    
    void messageWorker() {
        while (running_) {
            std::unique_lock<std::mutex> lock(message_queue_mutex_);
            message_queue_cv_.wait(lock, [this] { return !message_queue_.empty() || !running_; });
            
            if (!running_) break;
            
            if (!message_queue_.empty()) {
                auto message = message_queue_.front();
                message_queue_.pop();
                lock.unlock();
                
                processMessage(message.first, message.second);
            }
        }
    }
    
    void handleNewConnection() {
        struct sockaddr_in client_addr;
        socklen_t client_len = sizeof(client_addr);
        
        int client_socket = accept(server_socket_, (struct sockaddr*)&client_addr, &client_len);
        if (client_socket < 0) {
            if (errno != EAGAIN && errno != EWOULDBLOCK) {
                std::cerr << "Error accepting connection" << std::endl;
            }
            return;
        }
        
        // Set client socket to non-blocking
        if (fcntl(client_socket, F_SETFL, O_NONBLOCK) < 0) {
            std::cerr << "Error setting client socket to non-blocking" << std::endl;
            close(client_socket);
            return;
        }
        
        // Add client socket to epoll
        struct epoll_event event;
        event.events = EPOLLIN | EPOLLET; // Edge-triggered
        event.data.fd = client_socket;
        if (epoll_ctl(epoll_fd_, EPOLL_CTL_ADD, client_socket, &event) < 0) {
            std::cerr << "Error adding client socket to epoll" << std::endl;
            close(client_socket);
            return;
        }
        
        // Create client session
        {
            std::lock_guard<std::mutex> lock(clients_mutex_);
            clients_[client_socket] = ClientSession(client_socket, "", "", false, 0);
        }
        
        std::cout << "New client connected: " << inet_ntoa(client_addr.sin_addr) 
                  << ":" << ntohs(client_addr.sin_port) << std::endl;
    }
    
    void handleClientMessage(int client_socket) {
        char buffer[4096];
        ssize_t bytes_read;
        
        while ((bytes_read = recv(client_socket, buffer, sizeof(buffer), 0)) > 0) {
            // Queue message for processing
            {
                std::lock_guard<std::mutex> lock(message_queue_mutex_);
                message_queue_.emplace(client_socket, std::vector<char>(buffer, buffer + bytes_read));
            }
            message_queue_cv_.notify_one();
        }
        
        if (bytes_read == 0) {
            // Client disconnected
            disconnectClient(client_socket);
        } else if (errno != EAGAIN && errno != EWOULDBLOCK) {
            std::cerr << "Error reading from client socket" << std::endl;
            disconnectClient(client_socket);
        }
    }
    
    void processMessage(int client_socket, const std::vector<char>& data) {
        if (data.size() < sizeof(MessageHeader)) {
            return;
        }
        
        MessageHeader header;
        if (!MessageSerializer::deserialize(data.data(), sizeof(MessageHeader), header)) {
            return;
        }
        
        if (data.size() < header.message_length) {
            return; // Incomplete message
        }
        
        uint64_t start_time = MessageHeader::getCurrentTimestamp();
        
        MessageType msg_type = static_cast<MessageType>(header.message_type);
        switch (msg_type) {
            case MessageType::LOGIN:
                processLogin(client_socket, data);
                break;
            case MessageType::ORDER_REQUEST:
                processOrderRequest(client_socket, data);
                break;
            case MessageType::HEARTBEAT:
                processHeartbeat(client_socket);
                break;
            default:
                break;
        }
        
        uint64_t end_time = MessageHeader::getCurrentTimestamp();
        total_latency_ += (end_time - start_time);
        message_count_++;
    }
    
    void processLogin(int client_socket, const std::vector<char>& data) {
        LoginRequest login;
        if (!MessageSerializer::deserialize(data.data(), data.size(), login)) {
            return;
        }
        
        LoginResponse response;
        response.header = MessageHeader(MessageType::LOGIN_RESPONSE, ++sequence_number_);
        
        // Simple authentication (in real system, use proper authentication)
        if (strcmp(login.username, "trader") == 0 && strcmp(login.password, "password") == 0) {
            response.success = 1;
            response.setSessionId("session_" + std::to_string(client_socket));
            
            // Update client session
            {
                std::lock_guard<std::mutex> lock(clients_mutex_);
                auto it = clients_.find(client_socket);
                if (it != clients_.end()) {
                    it->second.authenticated = true;
                    it->second.session_id = "session_" + std::to_string(client_socket);
                    it->second.trader_id = std::string(login.username);
                }
            }
        } else {
            response.success = 0;
            response.setErrorMessage("Invalid credentials");
        }
        
        sendMessage(client_socket, response);
    }
    
    void processOrderRequest(int client_socket, const std::vector<char>& data) {
        // Check authentication
        {
            std::lock_guard<std::mutex> lock(clients_mutex_);
            auto it = clients_.find(client_socket);
            if (it == clients_.end() || !it->second.authenticated) {
                return;
            }
        }
        
        OrderRequest order;
        if (!MessageSerializer::deserialize(data.data(), data.size(), order)) {
            return;
        }
        
        // Create server order
        Order server_order;
        server_order.client_order_id = order.client_order_id;
        server_order.server_order_id = ++order_id_counter_;
        server_order.symbol = std::string(order.symbol);
        server_order.side = static_cast<OrderSide>(order.side);
        server_order.type = static_cast<OrderType>(order.order_type);
        server_order.quantity = order.quantity;
        server_order.price = order.price;
        server_order.trader_id = std::string(order.trader_id);
        server_order.status = OrderStatus::PENDING;
        server_order.filled_quantity = 0;
        server_order.remaining_quantity = order.quantity;
        server_order.average_price = 0;
        server_order.timestamp = MessageHeader::getCurrentTimestamp();
        
        // Simple order matching
        if (order.order_type == static_cast<uint8_t>(OrderType::MARKET)) {
            // Market order - fill at current market price
            std::lock_guard<std::mutex> lock(market_data_mutex_);
            auto it = market_data_.find(server_order.symbol);
            if (it != market_data_.end()) {
                uint64_t fill_price = (server_order.side == OrderSide::BUY) ? 
                                     it->second.ask_price : it->second.bid_price;
                server_order.status = OrderStatus::FILLED;
                server_order.filled_quantity = order.quantity;
                server_order.remaining_quantity = 0;
                server_order.average_price = fill_price;
                orders_filled_++;
                total_volume_ += order.quantity;
            }
        }
        
        // Store order
        {
            std::lock_guard<std::mutex> lock(orders_mutex_);
            orders_[server_order.server_order_id] = server_order;
        }
        
        orders_processed_++;
        
        // Send response
        OrderResponse response;
        response.header = MessageHeader(MessageType::ORDER_RESPONSE, ++sequence_number_);
        response.client_order_id = order.client_order_id;
        response.server_order_id = server_order.server_order_id;
        response.status = static_cast<uint8_t>(server_order.status);
        response.filled_quantity = server_order.filled_quantity;
        response.remaining_quantity = server_order.remaining_quantity;
        response.average_price = server_order.average_price;
        
        sendMessage(client_socket, response);
    }
    
    void processHeartbeat(int client_socket) {
        // Update last heartbeat time
        {
            std::lock_guard<std::mutex> lock(clients_mutex_);
            auto it = clients_.find(client_socket);
            if (it != clients_.end()) {
                it->second.last_heartbeat = MessageHeader::getCurrentTimestamp();
            }
        }
        
        Heartbeat heartbeat;
        sendMessage(client_socket, heartbeat);
    }
    
    template<typename T>
    void sendMessage(int client_socket, const T& message) {
        char buffer[sizeof(T)];
        if (MessageSerializer::serialize(message, buffer, sizeof(buffer))) {
            send(client_socket, buffer, sizeof(buffer), MSG_NOSIGNAL);
        }
    }
    
    void disconnectClient(int client_socket) {
        epoll_ctl(epoll_fd_, EPOLL_CTL_DEL, client_socket, nullptr);
        close(client_socket);
        
        {
            std::lock_guard<std::mutex> lock(clients_mutex_);
            clients_.erase(client_socket);
        }
        
        std::cout << "Client disconnected: " << client_socket << std::endl;
    }
    
    void marketDataSimulation() {
        std::random_device rd;
        std::mt19937 gen(rd());
        std::uniform_int_distribution<> price_change(-100, 100);
        std::uniform_int_distribution<> volume_change(0, 1000);
        
        while (running_) {
            std::this_thread::sleep_for(std::chrono::milliseconds(10)); // 100 updates per second
            
            std::lock_guard<std::mutex> lock(market_data_mutex_);
            for (auto& pair : market_data_) {
                auto& data = pair.second;
                int change = price_change(gen);
                data.bid_price += change;
                data.ask_price = data.bid_price + 100; // 1 cent spread
                data.last_price = data.bid_price;
                data.volume += volume_change(gen);
                data.trade_count++;
            }
        }
    }
    
    void statisticsReporting() {
        while (running_) {
            std::this_thread::sleep_for(std::chrono::seconds(10));
            
            uint64_t messages = message_count_.load();
            uint64_t latency = total_latency_.load();
            uint64_t orders = orders_processed_.load();
            uint64_t filled = orders_filled_.load();
            uint64_t volume = total_volume_.load();
            
            double avg_latency = messages > 0 ? (double)latency / messages : 0.0;
            
            std::cout << "\n=== HFT Server Statistics ===" << std::endl;
            std::cout << "Messages processed: " << messages << std::endl;
            std::cout << "Average latency: " << avg_latency << " microseconds" << std::endl;
            std::cout << "Orders processed: " << orders << std::endl;
            std::cout << "Orders filled: " << filled << std::endl;
            std::cout << "Fill rate: " << (orders > 0 ? (double)filled / orders * 100.0 : 0.0) << "%" << std::endl;
            std::cout << "Total volume: " << volume << std::endl;
            std::cout << "Active clients: " << clients_.size() << std::endl;
            std::cout << "=============================" << std::endl;
        }
    }
};

} // namespace hft

// Main function
int main() {
    hft::HFTServer server(8888);
    
    if (!server.start()) {
        std::cerr << "Failed to start HFT server" << std::endl;
        return 1;
    }
    
    std::cout << "HFT Server is running. Press Ctrl+C to stop..." << std::endl;
    
    // Run the server
    server.run();
    
    server.stop();
    return 0;
}
