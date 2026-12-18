#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <errno.h>
#include <signal.h>
#include <netdb.h>
#include <sys/socket.h>
#include "net.h"

#define MAX_LINE 4096

/* Connect to the server. Return -1 if connection fails. */
int connect_server(char *host, char *port)
{
    struct addrinfo hints;
    struct addrinfo *server;
    int sock;

    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;

    if (getaddrinfo(host, port, &hints, &server) != 0)
        return -1;

    sock = socket(server->ai_family, server->ai_socktype, server->ai_protocol);
    if (sock < 0) {
        freeaddrinfo(server);
        return -1;
    }

    if (connect(sock, server->ai_addr, server->ai_addrlen) < 0) {
        close(sock);
        freeaddrinfo(server);
        return -1;
    }

    freeaddrinfo(server);
    return sock;
}

/* Send the whole message. write() can send only part of the message. */
int send_message(int sock, char *message)
{
    int sent = 0;
    int length = strlen(message);

    while (sent < length) {
        int n = write(sock, message + sent, length - sent);
        if (n < 0) {
            if (errno == EINTR)
                continue;
            return -1;
        }
        if (n == 0)
            return -1;
        sent = sent + n;
    }

    return 0;
}

/* Check that the text contains only numbers. */
int is_number(char *text)
{
    int i;

    if (text[0] == '\0')
        return 0;

    for (i = 0; text[i] != '\0'; i++) {
        if (text[i] < '0' || text[i] > '9')
            return 0;
    }

    return 1;
}

/* Print all received bytes. */
int print_data(char *data, int length)
{
    int printed = 0;

    while (printed < length) {
        int n = write(STDOUT_FILENO, data + printed, length - printed);
        if (n < 0) {
            if (errno == EINTR)
                continue;
            return -1;
        }
        if (n == 0)
            return -1;
        printed = printed + n;
    }

    return 0;
}

/* Read exactly length bytes. Used by fetch to get the job output. */
int receive_data(int sock, char *data, int length)
{
    int received = 0;

    while (received < length) {
        int n = read(sock, data + received, length - received);
        if (n < 0) {
            if (errno == EINTR)
                continue;
            return -1;
        }
        if (n == 0)
            return -1;
        received = received + n;
    }

    return 0;
}

int main(int argc, char *argv[])
{
    int sock;
    int port;
    int timeout;
    int priority = 0;
    int length;
    int result;
    char request[MAX_LINE];
    char answer[MAX_LINE];

    signal(SIGPIPE, SIG_IGN);

    if (argc < 5) {
        fprintf(stderr, "Usage: ./client host port submit \"command\" timeout [priority]\n");
        fprintf(stderr, "       ./client host port status job-id\n");
        fprintf(stderr, "       ./client host port cancel job-id\n");
        fprintf(stderr, "       ./client host port fetch job-id\n");
        return 2;
    }

    /* Check the port number. */
    if (!is_number(argv[2])) {
        fprintf(stderr, "client: invalid port\n");
        return 2;
    }
    port = atoi(argv[2]);
    if (port < 1 || port > 65535) {
        fprintf(stderr, "client: invalid port\n");
        return 2;
    }

    /* Make the message that will be sent to the server. */
    if (strcmp(argv[3], "submit") == 0) {
        if (argc != 6 && argc != 7) {
            fprintf(stderr, "client: wrong submit arguments\n");
            return 2;
        }

        if (!is_number(argv[5]) || argv[4][0] == '\0' || strpbrk(argv[4], "\r\n")) {
            fprintf(stderr, "client: wrong timeout or empty command\n");
            return 2;
        }
        timeout = atoi(argv[5]);
        if (timeout < 1) {
            fprintf(stderr, "client: wrong timeout or empty command\n");
            return 2;
        }

        if (argc == 7) {
            if (!is_number(argv[6])) {
                fprintf(stderr, "client: priority must be from 0 to 9\n");
                return 2;
            }
            priority = atoi(argv[6]);
            if (priority < 0 || priority > 9) {
                fprintf(stderr, "client: priority must be from 0 to 9\n");
                return 2;
            }
        }

        length = snprintf(request, sizeof(request), "SUBMIT %d %d %s\n",
                          timeout, priority, argv[4]);
    }
    else if (strcmp(argv[3], "status") == 0 ||
             strcmp(argv[3], "cancel") == 0 ||
             strcmp(argv[3], "fetch") == 0) {
        if (argc != 5) {
            fprintf(stderr, "client: wrong arguments\n");
            return 2;
        }

        if (strcmp(argv[3], "status") == 0)
            length = snprintf(request, sizeof(request), "STATUS %s\n", argv[4]);
        else if (strcmp(argv[3], "cancel") == 0)
            length = snprintf(request, sizeof(request), "CANCEL %s\n", argv[4]);
        else
            length = snprintf(request, sizeof(request), "FETCH %s\n", argv[4]);
    }
    else {
        fprintf(stderr, "client: unknown command\n");
        return 2;
    }

    if (length < 0 || length >= MAX_LINE) {
        fprintf(stderr, "client: request is too long\n");
        return 2;
    }

    /* Connect to the server. */
    sock = connect_server(argv[1], argv[2]);
    if (sock < 0) {
        fprintf(stderr, "client: cannot connect to %s:%d\n", argv[1], port);
        return 3;
    }

    /* Send request and receive the first answer line. */
    if (send_message(sock, request) < 0) {
        fprintf(stderr, "client: cannot send request\n");
        close(sock);
        return 2;
    }

    result = read_line(sock, answer, sizeof(answer));
    if (result <= 0) {
        fprintf(stderr, "client: server did not answer\n");
        close(sock);
        return 2;
    }

    /* FETCH has a header first, then the output bytes. */
    if (strcmp(argv[3], "fetch") == 0) {
        if (strncmp(answer, "OK ", 3) == 0) {
            long bytes;
            char buffer[1024];

            bytes = strtol(answer + 3, NULL, 10);
            if (bytes < 0) {
                fprintf(stderr, "client: wrong fetch answer\n");
                close(sock);
                return 2;
            }

            while (bytes > 0) {
                int part = bytes > 1024 ? 1024 : (int)bytes;

                if (receive_data(sock, buffer, part) < 0) {
                    fprintf(stderr, "client: cannot receive output\n");
                    close(sock);
                    return 2;
                }

                if (print_data(buffer, part) < 0) {
                    fprintf(stderr, "client: cannot print output\n");
                    close(sock);
                    return 2;
                }

                bytes = bytes - part;
            }
        }
        else {
            fprintf(strstr(answer, " UNKNOWN") ? stdout : stderr, "%s\n", answer);
            close(sock);
            if (strstr(answer, "NOT FINISHED") != NULL)
                return 1;
            if (strstr(answer, "ALREADY FINISHED") != NULL)
                return 1;
            return 2;
        }
    }
    else {
        printf("%s\n", answer);

        if (strstr(answer, "UNKNOWN") != NULL ||
            strncmp(answer, "ERROR", 5) == 0) {
            close(sock);
            return 2;
        }

        if (strstr(answer, "ALREADY FINISHED") != NULL) {
            close(sock);
            return 1;
        }
    }

    close(sock);
    return 0;
}
