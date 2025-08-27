#include "msocket.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#define LOCAL_IP "127.0.0.1"
#define LOCAL_PORT 12345
#define REMOTE_IP "127.0.0.1"
#define REMOTE_PORT 12346
#define BUFFER_SIZE 1024

int main() {
    char buffer[BUFFER_SIZE];
    FILE *file;
    ssize_t read_bytes, sent_bytes;

   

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

    // Open file to send
    file = fopen("large_file.txt", "r");
    if (!file) {
        perror("fopen");
        m_close(sock);
        exit(EXIT_FAILURE);
    }

    // Read from file and send over MTP
    while ((read_bytes = fread(buffer, 1, BUFFER_SIZE, file)) > 0) {
        sent_bytes = m_sendto(sock, buffer, read_bytes, 0, NULL, 0);
        if (sent_bytes < 0) {
            perror("m_sendto");
            break;
        }
    }

    fclose(file);
    m_close(sock);

    


    return 0;
}
