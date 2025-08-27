#include "msocket.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#define LOCAL_IP "127.0.0.1"
#define LOCAL_PORT 12346
#define REMOTE_IP "127.0.0.1"
#define REMOTE_PORT 12345
#define BUFFER_SIZE 1024

int main() {
    char buffer[BUFFER_SIZE];
    FILE *file;
    ssize_t received_bytes;

   
    // Create MTP socket
    int sock = m_socket(AF_INET, SOCK_MTP, 0);
    if (sock < 0) {
        perror("m_socket");
        exit(EXIT_FAILURE);
    }

    // Bind MTP socket
    if (m_bind(sock, LOCAL_IP, LOCAL_PORT, REMOTE_IP, REMOTE_PORT) < 0) {
        perror("m_bind");
        m_close(sock);
        exit(EXIT_FAILURE);
    }

    // Open file to write received data
    file = fopen("received_file.txt", "w");
    if (!file) {
        perror("fopen");
        m_close(sock);
        exit(EXIT_FAILURE);
    }

    // Receive data from MTP and write to file
    while ((received_bytes = m_recvfrom(sock, buffer, BUFFER_SIZE, 0, NULL, NULL)) > 0) {
        fwrite(buffer, 1, received_bytes, file);
    }

    fclose(file);
    m_close(sock);


 

    return 0;
}
