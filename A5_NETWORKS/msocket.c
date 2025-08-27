#include "msocket.h"
#include <sys/types.h>
#include <sys/socket.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/ipc.h>
#include <sys/shm.h>
#include <errno.h>
#include <string.h>

int semid1, semid2;
struct sembuf pop, vop ; 
SOCK_INFO* sock_info;
SharedMemory* sm;



//functions for buffer handling

// Checks if the buffer is full
int isBufferFull(int count, int capacity) {
    return count == capacity;
}

// Checks if the buffer is empty
int isBufferEmpty(int count) {
    return count == 0;
}



// Add a message to the send buffer
int enqueueSendBuffer(CircSendBuff *buff, Message msg) {
    if (isBufferFull(buff->count, S_CAP)) {
        return FALSE; // Buffer is full
    }
    time(&msg.timestamp); // Set the timestamp to the current time
    buff->buffer[buff->tail] = msg;
    buff->tail = (buff->tail + 1) % S_CAP;
    buff->count++;
    return TRUE;
}

// Remove a message from the send buffer
int dequeueSendBuffer(CircSendBuff *buff, Message *msg) {
    if (isBufferEmpty(buff->count)) {
        return FALSE; // Buffer is empty
    }
    
    *msg = buff->buffer[buff->head];
    buff->head = (buff->head + 1) % S_CAP;
    buff->count--;
    return TRUE;
}


// Add a message to the receive buffer
int enqueueRecvBuffer(CircRecvBuff *buff, Message msg) {
    if (isBufferFull(buff->count, R_CAP)) {
        return FALSE; // Buffer is full
    }
    
    buff->buffer[buff->tail] = msg;
    buff->tail = (buff->tail + 1) % R_CAP;
    buff->count++;
    return TRUE;
}

// Remove a message from the receive buffer
int dequeueRecvBuffer(CircRecvBuff *buff, Message *msg) {
    if (isBufferEmpty(buff->count)) {
        return FALSE; // Buffer is empty
    }
    
    *msg = buff->buffer[buff->head];
    buff->head = (buff->head + 1) % R_CAP;
    buff->count--;
    return TRUE;
}




int dropMessage(float p) {
   
    float randomNumber = (float)rand() / RAND_MAX; 
    if (randomNumber < p) {
        return 1; // Indicating the message should be dropped
    } else {
        return 0; // Indicating the message should be processed
    }
}





// m_socket, m_bind, m_sendto, m_recvfrom, and m_close 

//returns socketd_id if successful,else returns error
int m_socket(int domain, int type, int protocol) {
    if (type != SOCK_MTP) {
        errno = EINVAL;
        return -1;
    }

    int i;
    for (i = 0; i < N; i++) {
        if (!sm->sockets[i].is_allocated) {
            sm->sockets[i].is_allocated = 1;
            break;
        }
    }

    if (i == N) {
        errno = ENOBUFS;
        return -1;
    }

   
    P(semid1); // Wait on semid1 to ensure exclusive access
    
    V(semid2); // Signal semid2 to notify the init process that it can proceed

    // Wait for the init process to complete socket creation
    P(semid1); // Re-wait on semid1 to ensure the operation by init process is completed

    if (sock_info->sock_id == -1) {
        errno = sock_info->errorno;
        sm->sockets[i].is_allocated = 0;
        memset(sock_info, 0, sizeof(SOCK_INFO));
        V(semid2); // Signal semid2 to unlock any waiting operations before returning
        return -1;
    }

    sm->sockets[i].udp_socket_id = sock_info->sock_id;
    memset(sock_info, 0, sizeof(SOCK_INFO));
      
    V(semid2); // Signal semid2 to unlock any waiting operations

    return i;
}


//returns 0 if successful,else returns error
int m_bind(int mtp_sock, const char* src_ip, int src_port, const char* dest_ip, int dest_port) {
    if (mtp_sock < 0 || mtp_sock >= N) {
        errno = EINVAL;
        return -1;
    }

    if (!sm->sockets[mtp_sock].is_allocated) {
        errno = EBADF;
        return -1;
    }

    // Setup SOCK_INFO for the bind operation
    sock_info->sock_id = sm->sockets[mtp_sock].udp_socket_id;
    strncpy(sock_info->IP, src_ip, INET_ADDRSTRLEN - 1);
    sock_info->IP[INET_ADDRSTRLEN - 1] = '\0';
    sock_info->port = src_port;

    
    P(semid1); // Wait on semid1 to ensure exclusive access

    // Notify init process to perform the bind operation
    V(semid2); // Signal semid2 to notify the init process that it can proceed

    // Wait for the init process to complete bind operation
    P(semid1); // Re-wait on semid1 to ensure the operation by init process is completed

    if (sock_info->sock_id == -1) {
        errno = sock_info->errorno;
        memset(sock_info, 0, sizeof(SOCK_INFO));
        V(semid2); // Signal semid2 to unlock any waiting operations before returning
        return -1;
    }

    strncpy(sm->sockets[mtp_sock].destination_ip, dest_ip, INET_ADDRSTRLEN - 1);
    sm->sockets[mtp_sock].destination_ip[INET_ADDRSTRLEN - 1] = '\0';
    sm->sockets[mtp_sock].destination_port = dest_port;
    memset(sock_info, 0, sizeof(SOCK_INFO));
    
    V(semid2); // Signal semid2 to unlock any waiting operations

    return 0;
}



//returns number of bytes sent if successful,else returns error
ssize_t m_sendto(int mtp_sock, const void* msg, size_t len, int flags, const struct sockaddr_in* dest_addr, socklen_t addrlen) {
    // Validate the MTP socket descriptor
    if (mtp_sock < 0 || mtp_sock >= N || !sm->sockets[mtp_sock].is_allocated) {
        errno = EBADF;
        return -1;
    }

    // Ensure the destination matches the bound address
    if (strcmp(inet_ntoa(dest_addr->sin_addr), sm->sockets[mtp_sock].destination_ip) != 0 ||
        ntohs(dest_addr->sin_port) != sm->sockets[mtp_sock].destination_port) {
        errno = ENOTCONN; // The socket is not connected to the destination
        return -1;
    }

    // Check for buffer space
    if (isBufferFull(sm->sockets[mtp_sock].send_buffer.count, S_CAP)) {
        errno = ENOBUFS;
        return -1;
    }

    // Construct the message with type, sequence number, and data
    char formatted_msg[3 + len]; // 1 byte for type, 2 bytes for sequence number, rest for data
    formatted_msg[0] = '1'; // Data message indicator
    int seq_num = (sm->sockets[mtp_sock].swnd.LFS + 1) % 16; // Simplified sequence number handling
    sprintf(&formatted_msg[1], "%02d", seq_num); // Format sequence number as 2-digit string

    if (len > MESSAGE_SIZE) len = MESSAGE_SIZE;
    memcpy(&formatted_msg[3], msg, len); // Copy the user message to the formatted message

    // Convert formatted_msg to Message type and enqueue in send buffer
    Message mtp_message;
    mtp_message.type = MSG_TYPE_DATA; // Assuming data message type for simplicity
    mtp_message.seq_num = seq_num;
    memcpy(mtp_message.data, &formatted_msg[3], len);

    if (!enqueueSendBuffer(&sm->sockets[mtp_sock].send_buffer, mtp_message)) {
        errno = ENOBUFS;
        return -1;
    }

    // Successfully enqueued message for sending by thread S
    return len;
}



//returns number of bytes received if successful,else returns error
ssize_t m_recvfrom(int mtp_sock, void* buf, size_t len, int flags, struct sockaddr_in* src_addr, socklen_t* addrlen) {
    // Check for a valid MTP socket descriptor
    if (mtp_sock < 0 || mtp_sock >= N || !sm->sockets[mtp_sock].is_allocated) {
        errno = EBADF; // Bad file descriptor
        return -1;
    }

    // Attempt to dequeue a message from the receive buffer
    Message message;
    if (!dequeueRecvBuffer(&sm->sockets[mtp_sock].receive_buffer, &message)) {
        errno = ENOMSG; // No message available
        return -1;
    }

    // Prepare to copy the message data to the user buffer
    size_t copy_len = len < MESSAGE_SIZE ? len : MESSAGE_SIZE;
    memcpy(buf, message.data, copy_len);

    // Construct the source address if requested
    if (src_addr != NULL && addrlen != NULL && *addrlen >= sizeof(struct sockaddr_in)) {
        struct sockaddr_in* src_in = (struct sockaddr_in*)src_addr;
        src_in->sin_family = AF_INET;
        inet_pton(AF_INET, sm->sockets[mtp_sock].destination_ip, &src_in->sin_addr);
        src_in->sin_port = htons(sm->sockets[mtp_sock].destination_port);
        *addrlen = sizeof(struct sockaddr_in);
    }

    return copy_len; // Return the number of bytes copied to buf
}


//returns 0 if successful,else returns error
int m_close(int mtp_sock) {
    // Validate the socket descriptor
    if (mtp_sock < 0 || mtp_sock >= N || !sm->sockets[mtp_sock].is_allocated) {
        errno = EBADF; // Bad file descriptor
        return -1;
    }

    // Close the actual UDP socket if it's open
    if (sm->sockets[mtp_sock].udp_socket_id >= 0) {
        close(sm->sockets[mtp_sock].udp_socket_id);
        sm->sockets[mtp_sock].udp_socket_id = -1; // Mark the UDP socket as closed
    }

    // Clean up the shared memory socket entry
    sm->sockets[mtp_sock].is_allocated = 0;
    sm->sockets[mtp_sock].process_id = -1;
    memset(sm->sockets[mtp_sock].destination_ip, 0, INET_ADDRSTRLEN);
    sm->sockets[mtp_sock].destination_port = 0;

    // Reset send and receive buffers
    sm->sockets[mtp_sock].send_buffer.head = 0;
    sm->sockets[mtp_sock].send_buffer.tail = 0;
    sm->sockets[mtp_sock].send_buffer.count = 0;

    sm->sockets[mtp_sock].receive_buffer.head = 0;
    sm->sockets[mtp_sock].receive_buffer.tail = 0;
    sm->sockets[mtp_sock].receive_buffer.count = 0;

    // Reset sliding windows
    sm->sockets[mtp_sock].swnd.LAR = -1;
    sm->sockets[mtp_sock].swnd.LFS = -1;
    sm->sockets[mtp_sock].swnd.SWS = WINDOW_SIZE;

    sm->sockets[mtp_sock].rwnd.LFR = -1;
    sm->sockets[mtp_sock].rwnd.LAF = WINDOW_SIZE - 1;
    sm->sockets[mtp_sock].rwnd.RWS = WINDOW_SIZE;

   
    return 0; // Successfully closed the socket
}
