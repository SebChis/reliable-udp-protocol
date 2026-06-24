#include <pthread.h>
#include <cstdlib>
#include <map>
#include <cstdint>
#include "lib.h"
#include "utils.h"
#include "protocol.h"
#include <poll.h>
#include <cassert>
#include <sys/timerfd.h>
#include <unistd.h>
#include <algorithm>
#include <cstring>

using namespace std;
int global_recv_buffer_bytes = 0;
int passive_sockfd = -1;

std::map<int, struct connection *> cons;

struct pollfd data_fds[MAX_CONNECTIONS];
/* Used for timers per connection */
struct pollfd timer_fds[MAX_CONNECTIONS];
int fdmax = 0;

int recv_data(int conn_id, char *buffer, int len)
{
    int size = 0;

    while (true) {
        pthread_mutex_lock(&cons[conn_id]->con_lock);

        if (!cons[conn_id]->recv_buffer.empty()) {
            size = std::min(len, (int)cons[conn_id]->recv_buffer.size());

            std::copy(cons[conn_id]->recv_buffer.begin(),
                      cons[conn_id]->recv_buffer.begin() + size,
                      buffer);

            cons[conn_id]->recv_buffer.erase(cons[conn_id]->recv_buffer.begin(),
                                        cons[conn_id]->recv_buffer.begin() + size);

            poli_tcp_ctrl_hdr ctrl_hdr;
            ctrl_hdr.protocol_id = POLI_PROTOCOL_ID;
            ctrl_hdr.conn_id = conn_id;
            ctrl_hdr.type = TYPE_CTRL;
            ctrl_hdr.ack_num = cons[conn_id]->rcv_base;
            ctrl_hdr.recv_window = cons[conn_id]->recv_buffer_bytes - cons[conn_id]->recv_buffer.size();

            sendto(cons[conn_id]->sockfd, &ctrl_hdr, sizeof(ctrl_hdr), 0,
                   (struct sockaddr *)&cons[conn_id]->servaddr, sizeof(cons[conn_id]->servaddr));

            pthread_mutex_unlock(&cons[conn_id]->con_lock);
            break;
        }

        pthread_mutex_unlock(&cons[conn_id]->con_lock);
        usleep(1000); 
    }

    return size;
}

void *receiver_handler(void *arg)
{

    char segment[MAX_SEGMENT_SIZE];
    int res;
    DEBUG_PRINT("Starting recviver handler\n");

    while (1) {

        int conn_id = -1;
        do {
            res = recv_message_or_timeout(segment, MAX_SEGMENT_SIZE, &conn_id);
            if (res == -14) {
                usleep(1000);
            }
        } while(res == -14);

        if (res > 0 && cons.find(conn_id) != cons.end()) {
            struct connection *con = cons[conn_id];
            
            pthread_mutex_lock(&con->con_lock);

            poli_tcp_data_hdr *hdr = (poli_tcp_data_hdr *)segment;

            if (hdr->protocol_id == POLI_PROTOCOL_ID) {
                if (hdr->type == TYPE_DATA) {
                    uint16_t seq = hdr->seq_num;
                    int payload_len = hdr->len;

                    if (payload_len >= 0 && payload_len <= MAX_DATA_SIZE 
                        && payload_len <= res - (int)sizeof(poli_tcp_data_hdr)) {
                        int current_free_space = con->recv_buffer_bytes - con->recv_buffer.size();

                        if (current_free_space >= payload_len) {
                            
                            if (seq == con->rcv_base) {
                                con->recv_buffer.insert(con->recv_buffer.end(),
                                                        segment + sizeof(poli_tcp_data_hdr),
                                                        segment + sizeof(poli_tcp_data_hdr) + payload_len);
                                con->rcv_base++;

                                while (con->out_of_order_packets.find(con->rcv_base) != con->out_of_order_packets.end()) {
                                    InFlightPacket &next_pkt = con->out_of_order_packets[con->rcv_base];
                                    
                                    con->recv_buffer.insert(con->recv_buffer.end(),
                                                            next_pkt.payload,
                                                            next_pkt.payload + next_pkt.hdr.len);
                                                            
                                    con->out_of_order_packets.erase(con->rcv_base);
                                    con->rcv_base++;
                                }
                            } 
                            else if (seq > con->rcv_base) {
                                uint16_t diff = seq - con->rcv_base;
                                if (diff < 32768 && con->out_of_order_packets.find(seq) == con->out_of_order_packets.end()) {
                                    InFlightPacket pkt;
                                    memcpy(&pkt.hdr, hdr, sizeof(poli_tcp_data_hdr));
                                    memcpy(pkt.payload, segment + sizeof(poli_tcp_data_hdr), payload_len);
                                    con->out_of_order_packets[seq] = pkt;
                                }
                            }
                        }
                    }

                    poli_tcp_ctrl_hdr ack_hdr;
                    ack_hdr.protocol_id = POLI_PROTOCOL_ID;
                    ack_hdr.conn_id = conn_id;
                    ack_hdr.type = TYPE_CTRL;
                    ack_hdr.ack_num = con->rcv_base;
                    ack_hdr.recv_window = con->recv_buffer_bytes - con->recv_buffer.size();

                    sendto(con->sockfd, &ack_hdr, sizeof(ack_hdr), 0,
                           (struct sockaddr *)&con->servaddr, sizeof(con->servaddr));
                }
                else if (hdr->type == TYPE_CTRL) {
                    poli_tcp_ctrl_hdr ack_hdr;
                    ack_hdr.protocol_id = POLI_PROTOCOL_ID;
                    ack_hdr.conn_id = conn_id;
                    ack_hdr.type = TYPE_CTRL;
                    ack_hdr.ack_num = con->rcv_base;
                    ack_hdr.recv_window = con->recv_buffer_bytes - con->recv_buffer.size();

                    sendto(con->sockfd, &ack_hdr, sizeof(ack_hdr), 0,
                           (struct sockaddr *)&con->servaddr, sizeof(con->servaddr));
                }
            }

            pthread_mutex_unlock(&con->con_lock);
        }
    } 
}

int wait4connect(uint32_t ip, uint16_t port)
{
    /* TODO: Implement the Three Way Handshake on the receiver part. This blocks
     * until a connection is established. */

    struct connection *con = new connection();

    static int next_conn_id = 1; 
    int conn_id = next_conn_id++;

    struct sockaddr_in client_addr;
    socklen_t client_len = sizeof(client_addr);
    char buffer[MAX_SEGMENT_SIZE];
    poli_tcp_ctrl_hdr *ctrl_hdr = (poli_tcp_ctrl_hdr *)buffer;

    extern int passive_sockfd;
    while (1) {
        memset(buffer, 0, MAX_SEGMENT_SIZE);
        int n = recvfrom(passive_sockfd, buffer, MAX_SEGMENT_SIZE,
            0, (struct sockaddr *)&client_addr, &client_len);

        if (n >= (int)sizeof(poli_tcp_ctrl_hdr) &&
            ctrl_hdr->protocol_id == POLI_PROTOCOL_ID &&
            ctrl_hdr->type == TYPE_SYN) {
            break;
        }
    }

    con->sockfd = socket(AF_INET, SOCK_DGRAM, 0);
    assert(con->sockfd >= 0);

    struct sockaddr_in local_addr;
    memset(&local_addr, 0, sizeof(local_addr));
    local_addr.sin_family = AF_INET;
    local_addr.sin_addr.s_addr = INADDR_ANY;
    local_addr.sin_port = htons(0);
    bind(con->sockfd, (struct sockaddr *)&local_addr, sizeof(local_addr));

    socklen_t local_len = sizeof(local_addr);
    getsockname(con->sockfd, (struct sockaddr *)&local_addr, &local_len);
    uint16_t new_port = local_addr.sin_port;

    char syn_ack_buf[sizeof(poli_tcp_ctrl_hdr) + sizeof(uint16_t)];
    poli_tcp_ctrl_hdr *syn_ack_hdr = (poli_tcp_ctrl_hdr *)syn_ack_buf;
    
    syn_ack_hdr->protocol_id = POLI_PROTOCOL_ID;
    syn_ack_hdr->conn_id = conn_id;
    syn_ack_hdr->type = TYPE_SYN_ACK;
    syn_ack_hdr->ack_num = 0;
    extern int global_recv_buffer_bytes;
    syn_ack_hdr->recv_window = global_recv_buffer_bytes;

    memcpy(syn_ack_buf + sizeof(poli_tcp_ctrl_hdr), &new_port, sizeof(uint16_t));

    struct timeval tv;
    tv.tv_sec = 0;
    tv.tv_usec = 200000;
    setsockopt(con->sockfd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

    while (1) {
        sendto(con->sockfd, syn_ack_buf, sizeof(syn_ack_buf), 0, (struct sockaddr *)&client_addr, client_len);

        memset(buffer, 0, MAX_SEGMENT_SIZE);
        int n = recvfrom(con->sockfd, buffer, MAX_SEGMENT_SIZE, 0, NULL, NULL);

        if (n >= (int)sizeof(poli_tcp_ctrl_hdr)) {
            poli_tcp_ctrl_hdr *ack_hdr = (poli_tcp_ctrl_hdr *)buffer;
            if (ack_hdr->protocol_id == POLI_PROTOCOL_ID && 
               (ack_hdr->type == TYPE_ACK || ack_hdr->type == TYPE_DATA)) {
                break;
            }
        }
    }

    tv.tv_sec = 0;
    tv.tv_usec = 0;
    setsockopt(con->sockfd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

    con->conn_id = conn_id;
    con->servaddr = client_addr;

    con->rcv_base = 0; 
    con->recv_buffer_bytes = global_recv_buffer_bytes;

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

    DEBUG_PRINT("Conexiune %d stabilita, portul este: %d\n", conn_id, ntohs(new_port));

    return conn_id;
}

void init_receiver(int recv_buffer_bytes)
{
    pthread_t thread1;
    int ret;

    /* TODO: Create the connection socket and bind it to 8031 */

    global_recv_buffer_bytes = recv_buffer_bytes;

    passive_sockfd = socket(AF_INET, SOCK_DGRAM, 0);
    assert(passive_sockfd >= 0);

    struct sockaddr_in servaddr;
    memset(&servaddr, 0, sizeof(servaddr));
    servaddr.sin_family = AF_INET;
    servaddr.sin_addr.s_addr = INADDR_ANY;
    servaddr.sin_port = htons(8032);

    ret = bind(passive_sockfd, (const struct sockaddr *)&servaddr, sizeof(servaddr));
    assert(ret == 0);

    DEBUG_PRINT("Receiver initializat\n");

    ret = pthread_create(&thread1, NULL, receiver_handler, NULL);
    assert(ret == 0);
}
