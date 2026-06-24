#include <pthread.h>
#include <cstdlib>
#include <map>
#include <cstdint>
#include "lib.h"
#include "utils.h"
#include "protocol.h"
#include <cassert>
#include <poll.h>
#include <sys/timerfd.h>
#include <algorithm>
#include <cstring>
#include <unistd.h>

using namespace std;

int global_max_window_seq = 20;

std::map<int, struct connection *> cons;

struct pollfd data_fds[MAX_CONNECTIONS];
/* Used for timers per connection */
struct pollfd timer_fds[MAX_CONNECTIONS];
int fdmax = 0;

int send_data(int conn_id, char *buffer, int len)
{
    while (true) {
        pthread_mutex_lock(&cons[conn_id]->con_lock);
        if (cons[conn_id]->send_buffer.size() + len > 500 * 1024) {
            pthread_mutex_unlock(&cons[conn_id]->con_lock);

            usleep(5000);
            continue;
        }

        cons[conn_id]->send_buffer.insert(cons[conn_id]->send_buffer.end(), buffer, buffer + len);
        pthread_mutex_unlock(&cons[conn_id]->con_lock);
        break;
    }

    return len;
}

void *sender_handler(void *arg)
{
    int res = 0;
    char buf[MAX_SEGMENT_SIZE];

    while (1) {

        if (cons.size() == 0) {
            continue;
        }
        
        for (auto const& [conn_id, con] : cons) {
            pthread_mutex_lock(&con->con_lock);

            while (!con->send_buffer.empty() &&
                   (uint16_t)(con->next_seq_num - con->send_base) < con->max_window_seq &&
                   con->rwnd > 0) {
                int chunk_size = std::min({(int)con->send_buffer.size(), MAX_DATA_SIZE, (int)con->rwnd});
                
                InFlightPacket pkt;
                memset(&pkt, 0, sizeof(pkt));

                pkt.hdr.protocol_id = POLI_PROTOCOL_ID;
                pkt.hdr.conn_id = con->conn_id;
                pkt.hdr.type = TYPE_DATA;
                pkt.hdr.seq_num = con->next_seq_num;
                pkt.hdr.len = chunk_size;

                std::copy(con->send_buffer.begin(), con->send_buffer.begin() + chunk_size, pkt.payload);
                con->send_buffer.erase(con->send_buffer.begin(), con->send_buffer.begin() + chunk_size);

                char send_buf[MAX_SEGMENT_SIZE];
                memcpy(send_buf, &pkt.hdr, sizeof(poli_tcp_data_hdr));
                memcpy(send_buf + sizeof(poli_tcp_data_hdr), pkt.payload, chunk_size);

                sendto(con->sockfd, send_buf, sizeof(poli_tcp_data_hdr) + chunk_size, 0,
                       (struct sockaddr *)&con->servaddr, sizeof(con->servaddr));

                con->unacked_packets[con->next_seq_num] = pkt;
                
                con->next_seq_num++;
                con->rwnd -= chunk_size;
            }
            pthread_mutex_unlock(&con->con_lock);
        }

        int recv_conn_id = -1;
        res = recv_message_or_timeout(buf, MAX_SEGMENT_SIZE, &recv_conn_id);
        
        if (res == -14) {
            usleep(1000);
            continue; 
        }

        if (cons.find(recv_conn_id) == cons.end()) continue;
        struct connection *con = cons[recv_conn_id];
        
        pthread_mutex_lock(&con->con_lock);

        if (res > 0) {
            poli_tcp_ctrl_hdr *ctrl_hdr = (poli_tcp_ctrl_hdr *)buf;
            
            if (ctrl_hdr->protocol_id == POLI_PROTOCOL_ID && ctrl_hdr->type == TYPE_CTRL) {
                uint16_t acked_seq = ctrl_hdr->ack_num;
                auto it = con->unacked_packets.begin();

                while (it != con->unacked_packets.end()) {
                    uint16_t seq = it->first;
                    uint16_t diff = acked_seq - seq;

                    if (diff > 0 && diff < 32768) {
                        it = con->unacked_packets.erase(it);
                    } else {
                        ++it;
                    }
                }
                
                con->send_base = acked_seq;
                con->rwnd = ctrl_hdr->recv_window;
            }
        } 
        else if (res == -1) {
            for (auto const& [seq, pkt] : con->unacked_packets) {
                char send_buf[MAX_SEGMENT_SIZE];
                memcpy(send_buf, &pkt.hdr, sizeof(poli_tcp_data_hdr));
                memcpy(send_buf + sizeof(poli_tcp_data_hdr), pkt.payload, pkt.hdr.len);
                sendto(con->sockfd, send_buf, sizeof(poli_tcp_data_hdr) + pkt.hdr.len, 0,
                       (struct sockaddr *)&con->servaddr, sizeof(con->servaddr));
            }

            if (con->unacked_packets.empty() && !con->send_buffer.empty() && con->rwnd == 0) {
                poli_tcp_ctrl_hdr probe;
                memset(&probe, 0, sizeof(probe));
                probe.protocol_id = POLI_PROTOCOL_ID;
                probe.conn_id = con->conn_id;
                probe.type = TYPE_CTRL;

                sendto(con->sockfd, &probe, sizeof(probe), 0,
                       (struct sockaddr *)&con->servaddr, sizeof(con->servaddr));
            }
        }

        pthread_mutex_unlock(&con->con_lock);
    }
}

int setup_connection(uint32_t ip, uint16_t port)
{
    /* Implement the sender part of the Three Way Handshake. Blocks
    until the connection is established */

    struct connection *con = new connection();
    int conn_id = 0;
    con->sockfd = socket(AF_INET, SOCK_DGRAM, 0);
    assert(con->sockfd >= 0);

    memset(&con->servaddr, 0, sizeof(con->servaddr));
    con->servaddr.sin_family = AF_INET;
    con->servaddr.sin_addr.s_addr = ip;
    con->servaddr.sin_port = port;

    poli_tcp_ctrl_hdr syn_hdr;
    memset(&syn_hdr, 0, sizeof(syn_hdr));
    syn_hdr.protocol_id = POLI_PROTOCOL_ID;
    syn_hdr.conn_id = conn_id;
    syn_hdr.type = TYPE_SYN;

    struct timeval tv;
    tv.tv_sec = 0;
    tv.tv_usec = 200000;
    setsockopt(con->sockfd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

    char buffer[MAX_SEGMENT_SIZE];
    uint16_t new_port = 0;
    uint16_t initial_window = 0;

    while (1) {
        sendto(con->sockfd, &syn_hdr, sizeof(syn_hdr), 0, 
               (struct sockaddr *)&con->servaddr, sizeof(con->servaddr));

        memset(buffer, 0, MAX_SEGMENT_SIZE);
        int n = recvfrom(con->sockfd, buffer, MAX_SEGMENT_SIZE, 0, NULL, NULL);

        if (n >= (int)(sizeof(poli_tcp_ctrl_hdr) + sizeof(uint16_t))) {
            poli_tcp_ctrl_hdr *recv_hdr = (poli_tcp_ctrl_hdr *)buffer;
            
            if (recv_hdr->protocol_id == POLI_PROTOCOL_ID && recv_hdr->type == TYPE_SYN_ACK) {
                memcpy(&new_port, buffer + sizeof(poli_tcp_ctrl_hdr), sizeof(uint16_t));
                initial_window = recv_hdr->recv_window;
                break;
            }
        }
    }

    tv.tv_sec = 0;
    tv.tv_usec = 0;
    setsockopt(con->sockfd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

    con->servaddr.sin_port = new_port;

    poli_tcp_ctrl_hdr ack_hdr;
    memset(&ack_hdr, 0, sizeof(ack_hdr));
    ack_hdr.protocol_id = POLI_PROTOCOL_ID;
    ack_hdr.conn_id = conn_id;
    ack_hdr.type = TYPE_ACK;

    sendto(con->sockfd, &ack_hdr, sizeof(ack_hdr), 0, 
           (struct sockaddr *)&con->servaddr, sizeof(con->servaddr));

    con->conn_id = conn_id;
    con->send_base = 0;
    con->next_seq_num = 0;
    con->rwnd = initial_window;

    con->max_window_seq = global_max_window_seq;

    data_fds[fdmax].fd = con->sockfd;
    data_fds[fdmax].events = POLLIN;

    timer_fds[fdmax].fd = timerfd_create(CLOCK_REALTIME,  0);
    timer_fds[fdmax].events = POLLIN;
    struct itimerspec spec;
    spec.it_value.tv_sec = 0;
    spec.it_value.tv_nsec = 30000000;
    spec.it_interval.tv_sec = 0;
    spec.it_interval.tv_nsec = 30000000;
    timerfd_settime(timer_fds[fdmax].fd, 0, &spec, NULL);
    fdmax++;

    pthread_mutex_init(&con->con_lock, NULL);
    cons.insert({conn_id, con});

    DEBUG_PRINT("Client conectat cu succes la noul port: %d\n", ntohs(new_port));

    return conn_id;
}

void init_sender(int speed, int delay)
{
    int bdp_bytes = speed * delay * 250; 
    global_max_window_seq = (bdp_bytes / MAX_DATA_SIZE) + 5;

    DEBUG_PRINT("Sender initializat.\n");

    pthread_t thread1;
    int ret;

    /* Create a thread that will*/
    ret = pthread_create(&thread1, NULL, sender_handler, NULL);
    assert(ret == 0);
}
