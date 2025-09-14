#include <arpa/inet.h>
#include <netdb.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <unistd.h>

#include <chrono>
#include <cstring>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <mutex>
#include <numeric>
#include <string>
#include <thread>
#include <vector>


static std::mutex log_mutex;
static std::ofstream log_file;

void log_line(const std::string &line) {
    using namespace std::chrono;
    auto now = system_clock::now();
    std::time_t t = system_clock::to_time_t(now);
    auto ms = duration_cast<milliseconds>(now.time_since_epoch()) % 1000;

    std::lock_guard<std::mutex> lk(log_mutex);
    if (!log_file.is_open()) return;
    char buf[64];
    std::strftime(buf, sizeof(buf), "%Y-%m-%d %H:%M:%S", std::localtime(&t));
    log_file << "[" << buf << "." << std::setfill('0') << std::setw(3) << ms.count() << "] " << line << "\n";
    log_file.flush();
}

bool contains_keyword(const std::vector<std::string> &keywords, const std::string &payload, std::string &found) {
    for (const auto &kw : keywords) {
        if (kw.empty()) continue;
        if (payload.find(kw) != std::string::npos) {
            found = kw;
            return true;
        }
    }
    return false;
}

void relay_loop(int src_fd, int dst_fd, bool client_to_server,
                const std::vector<std::string> &keywords,
                const std::string &peer_desc, const std::string &upstream_desc) {
    const size_t BUF_SIZE = 16 * 1024;
    std::vector<char> buffer(BUF_SIZE);

    while (true) {
        ssize_t r = recv(src_fd, buffer.data(), (int)BUF_SIZE, 0);
        if (r == 0) {
            log_line(peer_desc + " -> " + upstream_desc + ": connection closed by peer");
            break;
        } else if (r < 0) {
            if (errno == EINTR) continue;
            log_line(peer_desc + " -> " + upstream_desc + ": recv error: " + std::string(strerror(errno)));
            break;
        }

        std::string chunk(buffer.data(), (size_t)r);

        if (client_to_server) {
            std::string kw;
            if (contains_keyword(keywords, chunk, kw)) {
                log_line("BLOCKED keyword=\"" + kw + "\" from " + peer_desc + " (dropped " + std::to_string(r) + " bytes)");
                continue;
            }
        }

        ssize_t total_sent = 0;
        while (total_sent < r) {
            ssize_t s = send(dst_fd, buffer.data() + total_sent, (int)(r - total_sent), 0);
            if (s <= 0) {
                if (s < 0 && errno == EINTR) continue;
                log_line(peer_desc + " -> " + upstream_desc + ": send error: " + std::string(strerror(errno)));
                return;
            }
            total_sent += s;
        }

        log_line(peer_desc + " -> " + upstream_desc + ": forwarded " + std::to_string(r) + " bytes");
    }

    shutdown(dst_fd, SHUT_WR);
}

void handle_client(int client_fd, struct sockaddr_in client_addr,
                   const std::string &remote_host, int remote_port,
                   const std::vector<std::string> &keywords) {
    char client_ip[INET_ADDRSTRLEN];
    inet_ntop(AF_INET, &(client_addr.sin_addr), client_ip, INET_ADDRSTRLEN);
    int client_port = ntohs(client_addr.sin_port);
    std::string peer_desc = std::string(client_ip) + ":" + std::to_string(client_port);

    log_line("Accepted client " + peer_desc);

    struct addrinfo hints{}, *res = nullptr;
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;
    std::string port_str = std::to_string(remote_port);
    if (getaddrinfo(remote_host.c_str(), port_str.c_str(), &hints, &res) != 0 || !res) {
        log_line("Failed to resolve remote host " + remote_host);
        close(client_fd);
        return;
    }

    int remote_fd = socket(res->ai_family, res->ai_socktype, res->ai_protocol);
    if (remote_fd < 0) {
        log_line("Failed to create socket to remote: " + std::string(strerror(errno)));
        freeaddrinfo(res);
        close(client_fd);
        return;
    }

    if (connect(remote_fd, res->ai_addr, res->ai_addrlen) != 0) {
        log_line("Failed to connect to remote " + remote_host + ":" + port_str + " - " + std::string(strerror(errno)));
        freeaddrinfo(res);
        close(client_fd);
        close(remote_fd);
        return;
    }
    freeaddrinfo(res);

    struct sockaddr_in raddr{};
    socklen_t rlen = sizeof(raddr);
    if (getpeername(remote_fd, (struct sockaddr *)&raddr, &rlen) != 0) {
        log_line("Connected to remote (unknown addr)");
    }
    char remote_ip[INET_ADDRSTRLEN] = "unknown";
    int remote_p = remote_port;
    if (rlen == sizeof(raddr)) {
        inet_ntop(AF_INET, &(raddr.sin_addr), remote_ip, INET_ADDRSTRLEN);
        remote_p = ntohs(raddr.sin_port);
    }
    std::string upstream_desc = std::string(remote_ip) + ":" + std::to_string(remote_p);

    log_line("Connected " + peer_desc + " <-> " + upstream_desc);

    std::thread t1([client_fd, remote_fd, keywords, peer_desc, upstream_desc]() {
        relay_loop(client_fd, remote_fd, true, keywords, peer_desc, upstream_desc);
    });

    std::thread t2([client_fd, remote_fd, peer_desc, upstream_desc]() {
        std::vector<std::string> empty;
        relay_loop(remote_fd, client_fd, false, empty, upstream_desc, peer_desc);
    });

    t1.join();
    t2.join();

    log_line("Closing connection " + peer_desc + " <-> " + upstream_desc);
    close(client_fd);
    close(remote_fd);
}

int main(int argc, char *argv[]) {
    if (argc < 6) {
        std::cerr << "Usage: " << argv[0] << " <listen_port> <remote_host> <remote_port> <log_file> <comma_separated_keywords>\n";
        return 1;
    }

    int listen_port = std::stoi(argv[1]);
    std::string remote_host = argv[2];
    int remote_port = std::stoi(argv[3]);
    std::string log_path = argv[4];
    std::string keywords_arg = argv[5];

    std::vector<std::string> keywords;
    size_t pos = 0;
    while (true) {
        size_t p = keywords_arg.find(',', pos);
        if (p == std::string::npos) {
            std::string token = keywords_arg.substr(pos);
            if (!token.empty()) keywords.push_back(token);
            break;
        } else {
            std::string token = keywords_arg.substr(pos, p - pos);
            if (!token.empty()) keywords.push_back(token);
            pos = p + 1;
        }
    }

    log_file.open(log_path, std::ios::app);
    if (!log_file.is_open()) {
        std::cerr << "Failed to open log file: " << log_path << "\n";
        return 1;
    }

    log_line("Proxy starting. Listen:" + std::to_string(listen_port) + " -> " + remote_host + ":" + std::to_string(remote_port));
    if (keywords.empty()) {
        log_line("Keywords: <none>");
    } else {
        std::string joined = std::accumulate(std::next(keywords.begin()), keywords.end(), keywords[0],
                                             [](const std::string &a, const std::string &b) { return a + "," + b; });
        log_line("Keywords: [" + joined + "]");
    }

    int listen_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (listen_fd < 0) {
        log_line("Failed to create listen socket: " + std::string(strerror(errno)));
        return 1;
    }

    int opt = 1;
    setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    struct sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port = htons(listen_port);

    if (bind(listen_fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        log_line("Bind failed: " + std::string(strerror(errno)));
        close(listen_fd);
        return 1;
    }

    if (listen(listen_fd, 128) < 0) {
        log_line("Listen failed: " + std::string(strerror(errno)));
        close(listen_fd);
        return 1;
    }

    log_line("Listening on port " + std::to_string(listen_port));

    while (true) {
        struct sockaddr_in client_addr{};
        socklen_t client_len = sizeof(client_addr);
        int client_fd = accept(listen_fd, (struct sockaddr *)&client_addr, &client_len);
        if (client_fd < 0) {
            if (errno == EINTR) continue;
            log_line("Accept error: " + std::string(strerror(errno)));
            break;
        }

        std::thread conn_thread([client_fd, client_addr, remote_host, remote_port, keywords]() {
            handle_client(client_fd, client_addr, remote_host, remote_port, keywords);
        });
        conn_thread.detach();
    }

    close(listen_fd);
    log_line("Proxy shutting down.");
    log_file.close();
    return 0;
}
