#include <sys/socket.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/shm.h>
#include <errno.h>
#include <string.h>
#include <pthread.h>
#include "msocket.h"
#include <signal.h>



// Global shared memory pointer
SharedMemory *sm=NULL;
SOCK_INFO* sock_info = NULL;

// Forward declaration of thread function prototypes
void* handle_reception(void* arg);
void* handle_transmission(void* arg);

// Thread handles
pthread_t thread_r, thread_s,thread_g;



void process_received_data_message(int socket_index, int seq_num, const char *data, ssize_t data_len) {
    MTPSocketInfo *socket_info = &sm->sockets[socket_index];


    if (seq_num <= socket_info->rwnd.LAF && seq_num > socket_info->rwnd.LFR) {

        memcpy(socket_info->receive_buffer.buffer[seq_num % R_CAP].data, data, data_len);
        socket_info->receive_buffer.buffer[seq_num % R_CAP].seq_num = seq_num;
        socket_info->rwnd.LFR = seq_num; // Move the window forward. 

        // Send an ACK back. 
        char ack_msg[5]; //  MSG_TYPE_ACK, seq_num (2 bytes), window size (2 bytes).
        ack_msg[0] = MSG_TYPE_ACK;
        // Convert seq_num to network byte order and store it in the message.
        *((uint16_t *)(ack_msg + 1)) = htons(seq_num);
       
        *((uint16_t *)(ack_msg + 3)) = htons(R_CAP - (socket_info->rwnd.LAF - socket_info->rwnd.LFR));

        // Send the ACK message using the UDP socket.
        struct sockaddr_in dest_addr;
        memset(&dest_addr, 0, sizeof(dest_addr));
        dest_addr.sin_family = AF_INET;
        dest_addr.sin_port = htons(socket_info->destination_port);
        inet_pton(AF_INET, socket_info->destination_ip, &dest_addr.sin_addr);
        sendto(socket_info->udp_socket_id, ack_msg, sizeof(ack_msg), 0, (struct sockaddr *)&dest_addr, sizeof(dest_addr));
    }
}


void process_received_ack_message(int socket_index, int ack_seq_num) {
    MTPSocketInfo *socket_info = &sm->sockets[socket_index];

    // Check if the acked sequence number advances the window.
    if (ack_seq_num > socket_info->swnd.LAR) {
        // Update the send window accordingly.
        socket_info->swnd.LAR = ack_seq_num;

     
        for (int i = socket_info->send_buffer.head; i != socket_info->send_buffer.tail; i = (i + 1) % S_CAP) {
            if (socket_info->send_buffer.buffer[i].seq_num <= ack_seq_num) {
                // Message has been acknowledged, remove it from the buffer.
                socket_info->send_buffer.head = (socket_info->send_buffer.head + 1) % S_CAP;
                socket_info->send_buffer.count--;
            } else {
            
                break;
            }
        }
    }

}



void check_for_retransmissions(int socket_index) {
    MTPSocketInfo *socket_info = &sm->sockets[socket_index];
    time_t current_time = time(NULL);

    for (int i = 0; i < S_CAP; ++i) {
        // Assuming each message in the send buffer has a timestamp for when it was last sent.
        if (socket_info->send_buffer.buffer[i].seq_num != -1) { // Check if slot is used
            double diff = difftime(current_time, socket_info->send_buffer.buffer[i].timestamp);
            if (diff > T) { // T is the timeout threshold
                // Message needs retransmission
                Message *msg = &socket_info->send_buffer.buffer[i];
                struct sockaddr_in dest_addr;
                memset(&dest_addr, 0, sizeof(dest_addr));
                dest_addr.sin_family = AF_INET;
                dest_addr.sin_port = htons(socket_info->destination_port);
                inet_pton(AF_INET, socket_info->destination_ip, &dest_addr.sin_addr);

                // Resend the message
                sendto(socket_info->udp_socket_id, msg, sizeof(Message), 0, (struct sockaddr *)&dest_addr, sizeof(dest_addr));
                // Update the timestamp to the current time after retransmission
                socket_info->send_buffer.buffer[i].timestamp = time(NULL);
            }
        }
    }
}


void check_and_send_new_messages(int socket_index) {
    MTPSocketInfo *socket_info = &sm->sockets[socket_index];

    while (socket_info->send_buffer.count > 0 && (socket_info->swnd.LFS - socket_info->swnd.LAR) < socket_info->swnd.SWS) {
        Message msg = socket_info->send_buffer.buffer[socket_info->send_buffer.head]; // Get the next message to send
        if (msg.seq_num == -1) { // Indicates an empty slot or end of messages to send
            break;
        }

        struct sockaddr_in dest_addr;
        memset(&dest_addr, 0, sizeof(dest_addr));
        dest_addr.sin_family = AF_INET;
        dest_addr.sin_port = htons(socket_info->destination_port);
        inet_pton(AF_INET, socket_info->destination_ip, &dest_addr.sin_addr);

        // Send the message
        sendto(socket_info->udp_socket_id, &msg, sizeof(Message), 0, (struct sockaddr *)&dest_addr, sizeof(dest_addr));
        // Update LFS (Last Frame Sent)
        socket_info->swnd.LFS = msg.seq_num;

        // Remove the message from the buffer after sending
        socket_info->send_buffer.head = (socket_info->send_buffer.head + 1) % S_CAP;
        socket_info->send_buffer.count--;

        
    }
}









//function to handle reception
void* handle_reception(void* arg) {
    while (1) {
        fd_set readfds;
        struct timeval tv;
        tv.tv_sec = T / 2;
        tv.tv_usec = 0;
        int maxfd = -1;
        FD_ZERO(&readfds);

        // Populate fd_set
        for (int i = 0; i < N; i++) {
            if (sm->sockets[i].is_allocated) {
                FD_SET(sm->sockets[i].udp_socket_id, &readfds);
                if (sm->sockets[i].udp_socket_id > maxfd) {
                    maxfd = sm->sockets[i].udp_socket_id;
                }
            }
        }

        int retval = select(maxfd + 1, &readfds, NULL, NULL, &tv);
        if (retval == -1) {
          
            continue;
        } else if (retval) {
            // Handle incoming messages.
            for (int i = 0; i < N; i++) {
                if (sm->sockets[i].is_allocated && FD_ISSET(sm->sockets[i].udp_socket_id, &readfds)) {
                    char buffer[MESSAGE_SIZE + 4]; 
                    struct sockaddr_in src_addr;
                    socklen_t addrlen = sizeof(src_addr);
                    ssize_t msg_len = recvfrom(sm->sockets[i].udp_socket_id, buffer, sizeof(buffer), 0, (struct sockaddr*)&src_addr, &addrlen);

                    if (msg_len > 0) {
                        if (buffer[0] == '1') { // Data message
                            int seq_num = (buffer[1] - '0') * 10 + (buffer[2] - '0');
                            process_received_data_message(i, seq_num, buffer + 3, msg_len - 3);
                        } else if (buffer[0] == '0') { // ACK message
                            int ack_seq_num = (buffer[1] - '0') * 10 + (buffer[2] - '0');
                            process_received_ack_message(i, ack_seq_num);
                        }
                    }
                }
            }
        }
    }
    pthread_exit(NULL);
}






//function to handle transmission
void* handle_transmission(void* arg) {
    while (1) {
        // Iterate over all sockets to manage message sending and retransmissions.
        for (int i = 0; i < N; i++) {
            if (sm->sockets[i].is_allocated) {
                check_for_retransmissions(i);
                check_and_send_new_messages(i);
            }
        }

        // Sleep for less than T/2 to ensure timely retransmission and sending.
        struct timespec ts = { .tv_sec = T / 4, .tv_nsec = 0 };
        nanosleep(&ts, NULL);
    }

    pthread_exit(NULL);
}







void handle_socket_bind_operations() {
    int udp_socket;
    struct sockaddr_in addr;

    while (1) {
        
            P(semid1); // This waits for a signal from either m_socket or m_bind operation


        // (b) On being signaled, check SOCK_INFO
        if (sock_info->sock_id == 0 && strlen(sock_info->IP) == 0 && sock_info->port == 0) {
            // (c) If all fields are 0, it is an m_socket call
            udp_socket = socket(AF_INET, SOCK_DGRAM, 0);
            if (udp_socket == -1) {
                sock_info->errorno = errno; // Capture errno
                sock_info->sock_id = -1; // Indicate error
            } else {
                sock_info->sock_id = udp_socket; // Store the UDP socket ID
            }
        } else if (sock_info->sock_id != 0 && strlen(sock_info->IP) != 0 && sock_info->port != 0) {
            // (d) If sock_id, IP, and port are non-zero, it is a m_bind call
            memset(&addr, 0, sizeof(addr));
            addr.sin_family = AF_INET;
            addr.sin_port = htons(sock_info->port);
            addr.sin_addr.s_addr = inet_addr(sock_info->IP);
            if (bind(sock_info->sock_id, (struct sockaddr *)&addr, sizeof(addr)) == -1) {
                sock_info->errorno = errno; // Capture errno
                sock_info->sock_id = -1; // Reset sock_id to indicate error
            }
            
        }
        
        // Signal on Sem2 to indicate operation completion
        V(semid2); // Notify m_socket or m_bind in the main process that the operation has been completed


        // (e) Reset SOCK_INFO for the next operation
        memset(sock_info, 0, sizeof(SOCK_INFO));

        // Loop back to wait on Sem1 for the next operation
    }
}


void initialise() {
    for(int i = 0; i < N; i++) {
        sm->sockets[i].is_allocated = 0;
        sm->sockets[i].process_id = -1;
        sm->sockets[i].udp_socket_id = -1;
        memset(sm->sockets[i].destination_ip, 0, INET_ADDRSTRLEN);
        sm->sockets[i].destination_port = 0;

        // Initialize send buffer
        for (int j = 0; j < S_CAP; j++) {
            sm->sockets[i].send_buffer.buffer[j].type = MSG_TYPE_DATA; // Use existing type
            sm->sockets[i].send_buffer.buffer[j].seq_num = -1; // Indicates uninitialized
            memset(sm->sockets[i].send_buffer.buffer[j].data, 0, MESSAGE_SIZE);
            sm->sockets[i].send_buffer.buffer[j].timestamp = 0; // Timestamp uninitialized
        }
        sm->sockets[i].send_buffer.head = 0;
        sm->sockets[i].send_buffer.tail = 0;
        sm->sockets[i].send_buffer.count = 0;

        // Initialize receive buffer
        for (int j = 0; j < R_CAP; j++) {
            sm->sockets[i].receive_buffer.buffer[j].type = MSG_TYPE_DATA; // Use existing type
            sm->sockets[i].receive_buffer.buffer[j].seq_num = -1; // Indicates uninitialized
            memset(sm->sockets[i].receive_buffer.buffer[j].data, 0, MESSAGE_SIZE);
        }
        sm->sockets[i].receive_buffer.head = 0;
        sm->sockets[i].receive_buffer.tail = 0;
        sm->sockets[i].receive_buffer.count = 0;

        // Initialize sliding windows
        sm->sockets[i].swnd.LAR = -1;
        sm->sockets[i].swnd.LFS = -1;
        sm->sockets[i].swnd.SWS = WINDOW_SIZE;
        sm->sockets[i].rwnd.LFR = -1;
        sm->sockets[i].rwnd.LAF = WINDOW_SIZE - 1;
        sm->sockets[i].rwnd.RWS = WINDOW_SIZE;
    }
}



void cleanup_socket(int socket_index) {
    // Ensure the index is within bounds
    if (socket_index < 0 || socket_index >= N) return;

    
    MTPSocketInfo* socket = &sm->sockets[socket_index];

    // Reset the socket's attributes to their default values
    socket->is_allocated = 0;
    socket->process_id = -1;
    socket->udp_socket_id = -1; //  -1 indicates a closed or uninitialized socket
    memset(socket->destination_ip, 0, INET_ADDRSTRLEN);
    socket->destination_port = 0;

    // Clear the send and receive buffers
    memset(socket->send_buffer.buffer, 0, sizeof(socket->send_buffer.buffer));
    socket->send_buffer.head = 0;
    socket->send_buffer.tail = 0;
    socket->send_buffer.count = 0;

    memset(socket->receive_buffer.buffer, 0, sizeof(socket->receive_buffer.buffer));
    socket->receive_buffer.head = 0;
    socket->receive_buffer.tail = 0;
    socket->receive_buffer.count = 0;

    // Clear the temporary buffer for out-of-order messages, if applicable
    memset(socket->temp_buffer.buffer, 0, sizeof(socket->temp_buffer.buffer));
    socket->temp_buffer.count = 0;

    // Reset the sliding window parameters
    socket->swnd.LAR = -1;
    socket->swnd.LFS = -1;
    socket->swnd.SWS = WINDOW_SIZE;
    socket->rwnd.LFR = -1;
    socket->rwnd.LAF = WINDOW_SIZE - 1;
    socket->rwnd.RWS = WINDOW_SIZE;

    printf("Socket %d cleaned up\n", socket_index);
}



void* garbage_collector_thread(void* arg) {
    while (1) {
        for (int i = 0; i < N; ++i) {
            if (sm->sockets[i].is_allocated && sm->sockets[i].process_id > 0) {
                if (kill(sm->sockets[i].process_id, 0) == -1 && errno == ESRCH) {
                    // Process does not exist, clean up socket
                    cleanup_socket(i);
                }
            }
        }

        
        sleep(10); 
    }
    return NULL;
}


int main()
{
    srand(time(NULL));
    
    key_t key = ftok("/home/",'A');
    if(key == -1){
        perror("ftok");
        exit(1);
    }
    //create shared memory
    int shmid = shmget(key, sizeof(SOCK_INFO), 0777| IPC_CREAT );
    //attach shared memory
    sock_info = (SOCK_INFO *)shmat(shmid, (void *)0, 0);
    if(sock_info == (void *)-1){
        perror("shmat");
        exit(1);
    }
    //initialize the shared memory
    sock_info->sock_id = 0;
    memset(sock_info->IP, 0, INET_ADDRSTRLEN);
    sock_info->port = 0;
    sock_info->errorno = 0;
   
    key_t key1 = ftok("/home/",'C');
    if(key1 == -1){
        perror("ftok");
        exit(1);
    }
    key_t key2 = ftok("/home/",'D');    
    if(key2 == -1){
        perror("ftok");
        exit(1);
    }

    semid1 = semget(key1, 1, 0777|IPC_CREAT);
	semid2 = semget(key2, 1, 0777|IPC_CREAT);
    if(semid1 == -1 || semid2 == -1){
        perror("semget");
        exit(1);
    }

    semctl(semid1, 0, SETVAL, 0);
	semctl(semid2, 0, SETVAL, 1);
    //semaphore operations
    pop.sem_num = vop.sem_num = 0;
	pop.sem_flg = vop.sem_flg = 0;
	pop.sem_op = -1 ; vop.sem_op = 1 ;


    //SharedMemory initialization
    
    key_t adjkey=ftok("/home/",'B');
    if(adjkey == -1){
        perror("ftok");
        exit(1);
    }
    int adjshmid = shmget(adjkey, sizeof(SharedMemory), 0777| IPC_CREAT );
    //attach shared memory
    sm = (SharedMemory *)shmat(adjshmid, (void *)0, 0);
    if(sm == (void *)-1){
        perror("shmat");
        exit(1);
    }

    //initialize the shared memory
    initialise();



    //threads R and S

    // Create thread R for handling incoming messages
    if(pthread_create(&thread_r, NULL, handle_reception, NULL) != 0) {
        perror("Failed to create thread R");
        exit(EXIT_FAILURE);
    }

    // Create thread S for handling outgoing messages and timeouts
    if(pthread_create(&thread_s, NULL, handle_transmission, NULL) != 0) {
        perror("Failed to create thread S");
        exit(EXIT_FAILURE);
    }

    // Create thread G for garbage collection
    if(pthread_create(&thread_g, NULL, garbage_collector_thread, NULL) != 0) {
        perror("Failed to create thread G");
        exit(EXIT_FAILURE);
    }

    //main thread for handling socket and bind operations
    handle_socket_bind_operations();


    // Wait for threads to complete (if ever)
    pthread_join(thread_r, NULL);
    pthread_join(thread_s, NULL);
    pthread_join(thread_g, NULL);

    // Close and destroy semaphores


    semctl(semid1, 0, IPC_RMID,0);
    semctl(semid2, 0, IPC_RMID,0);
    shmdt(sock_info);
    shmctl(shmid, IPC_RMID, NULL);
    shmdt(sm);
    shmctl(adjshmid, IPC_RMID, NULL);


    return 0;
}