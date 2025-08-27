#ifndef MSOCKET_H
#define MSOCKET_H

#include <netinet/in.h>
#include <sys/types.h>
#include <sys/ipc.h>
#include <sys/sem.h>
#include <time.h>

#define WINDOW_SIZE 5 //  window size of 5 
#define MESSAGE_SIZE 1024 //  each message is 1 KB
#define SEQ_NUM_SIZE 4 // 4 bits for sequence numbers
#define N 25  // Maximum No of active sockets 
#define T 5   // Time out value in seconds
#define S_CAP 10 // MAX No of messages in the sender buffer
#define R_CAP 5  // MAX No of messages in the receiver buffer



extern int semid1, semid2; // Semaphore IDs
extern struct sembuf pop, vop ; // Semaphore operations
#define P(s) semop(s, &pop, 1) 
#define V(s) semop(s, &vop, 1)
#define TRUE 1
#define FALSE 0
#define SOCK_MTP 1



typedef struct {
    int sock_id;
    char IP[INET_ADDRSTRLEN];
    int port;
    int errorno;
} SOCK_INFO;



extern SOCK_INFO* sock_info;


void init_ipc_resources();
void cleanup_ipc_resources();

// Temporary buffer for storing out-of-order messages
typedef struct {
    char buffer[5][1200]; // Buffer to hold messages
    int count; // Number of messages currently stored 
} TempBuffer;

// Message structure for communication between sender and receiver
typedef enum {
    MSG_TYPE_DATA, // Indicates a data message
    MSG_TYPE_ACK,  // Indicates an acknowledgment message
} MessageType;

typedef struct {
    MessageType type; // Type of message (data or ACK)
    int seq_num; // Sequence number of the message
    char data[MESSAGE_SIZE]; // Message content
    time_t timestamp;       // Timestamp when the message was last sent
} Message;

// Circular buffer for sending messages
typedef struct {
    Message buffer[S_CAP];
    int head;
    int tail;
    int count;
} CircSendBuff;

// Circular buffer for receiving messages
typedef struct {
    Message buffer[R_CAP];
    int head;
    int tail;
    int count;
} CircRecvBuff;

// Send and Receive Window structures
typedef struct {
    int LAR; // Last Acknowledgment Received
    int LFS; // Last Frame Sent
    int SWS; // Send Window Size
} SendWindow;

typedef struct {
    int LFR; // Last Frame Received
    int LAF; // Largest Acceptable Frame
    int RWS; // Receive Window Size
} ReceiveWindow;

// MTP socket information structure
typedef struct {
    int is_allocated;
    pid_t process_id;
    int udp_socket_id;
    char destination_ip[INET_ADDRSTRLEN];
    int destination_port;
    CircSendBuff send_buffer;
    CircRecvBuff receive_buffer;
    TempBuffer temp_buffer; // Temporary buffer for out-of-order messages
    SendWindow swnd;
    ReceiveWindow rwnd;
} MTPSocketInfo;

typedef struct {
    MTPSocketInfo sockets[N];
} SharedMemory;

extern SharedMemory *sm;

// Function prototypes for buffer operations
int isBufferFull(int count, int capacity);
int isBufferEmpty(int count);
int enqueueSendBuffer(CircSendBuff *buff, Message message);
int dequeueSendBuffer(CircSendBuff *buff, Message *message);
int enqueueRecvBuffer(CircRecvBuff *buff, Message message);
int dequeueRecvBuffer(CircRecvBuff *buff, Message *message);



// Function prototypes
int m_socket(int domain, int type, int protocol);
int m_bind(int mtp_sock, const char* src_ip, int src_port, const char* dest_ip, int dest_port);
ssize_t m_sendto(int mtp_sock, const void* msg, size_t len, int flags, const struct sockaddr_in* dest_addr, socklen_t addrlen);
ssize_t m_recvfrom(int mtp_sock, void* buf, size_t len, int flags, struct sockaddr_in* src_addr, socklen_t* addrlen);
int m_close(int mtp_sock);

#endif // MSOCKET_H