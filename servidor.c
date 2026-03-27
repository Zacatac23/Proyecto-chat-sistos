/*
 * servidor.c — Chat Server
 * Universidad del Valle de Guatemala · Sistemas Operativos 2026
 *
 * Compilar: gcc -Wall -o servidor servidor.c -lpthread
 * Ejecutar: ./servidor <puerto>
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <pthread.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <time.h>
#include <signal.h>

#include "protocolo.h"

#define MAX_CLIENTS 100

/* ── Estructura de cliente en memoria ── */
typedef struct {
    char     username[32];
    char     ip[INET_ADDRSTRLEN];
    char     status[16];
    int      sockfd;
    int      activo;
    time_t   ultimo_mensaje;
} Cliente;

Cliente          lista[MAX_CLIENTS];
int              num_clientes = 0;
pthread_mutex_t  mutex_lista  = PTHREAD_MUTEX_INITIALIZER;

/* ─────────────────────────────────────────────
   Helpers
   ───────────────────────────────────────────── */

/* Envía un ChatPacket completo por un socket (loop para envíos parciales) */
static int enviar_pkt(int fd, ChatPacket *pkt)
{
    size_t  total   = sizeof(ChatPacket);
    size_t  enviado = 0;
    char   *ptr     = (char *)pkt;

    while (enviado < total) {
        ssize_t n = send(fd, ptr + enviado, total - enviado, 0);
        if (n <= 0) return -1;
        enviado += (size_t)n;
    }
    return 0;
}

/* Construye y envía un paquete OK */
static void send_ok(int fd, const char *dest, const char *msg)
{
    ChatPacket pkt;
    memset(&pkt, 0, sizeof(pkt));
    pkt.command = CMD_OK;
    strncpy(pkt.sender, "SERVER", 31);
    strncpy(pkt.target, dest, 31);
    strncpy(pkt.payload, msg, 956);
    pkt.payload_len = (uint16_t)strlen(pkt.payload);
    enviar_pkt(fd, &pkt);
}

/* Construye y envía un paquete ERROR */
static void send_error(int fd, const char *dest, const char *msg)
{
    ChatPacket pkt;
    memset(&pkt, 0, sizeof(pkt));
    pkt.command = CMD_ERROR;
    strncpy(pkt.sender, "SERVER", 31);
    strncpy(pkt.target, dest, 31);
    strncpy(pkt.payload, msg, 956);
    pkt.payload_len = (uint16_t)strlen(pkt.payload);
    enviar_pkt(fd, &pkt);
}

/* Broadcast CMD_DISCONNECTED a todos menos al que salió */
static void broadcast_disconnect(const char *username)
{
    ChatPacket pkt;
    memset(&pkt, 0, sizeof(pkt));
    pkt.command = CMD_DISCONNECTED;
    strncpy(pkt.sender, "SERVER", 31);
    strncpy(pkt.target, "ALL", 31);
    strncpy(pkt.payload, username, 956);
    pkt.payload_len = (uint16_t)strlen(pkt.payload);

    /* Copiar fds bajo el mutex; enviar fuera para no bloquear otros hilos */
    int fds[MAX_CLIENTS];
    int count = 0;
    pthread_mutex_lock(&mutex_lista);
    for (int i = 0; i < num_clientes; i++) {
        if (lista[i].activo && strcmp(lista[i].username, username) != 0)
            fds[count++] = lista[i].sockfd;
    }
    pthread_mutex_unlock(&mutex_lista);

    for (int i = 0; i < count; i++)
        enviar_pkt(fds[i], &pkt);
}

/* Broadcast CMD_MSG a TODOS los clientes activos (incluyendo remitente) */
static void broadcast_msg(const char *from, const char *msg)
{
    ChatPacket pkt;
    memset(&pkt, 0, sizeof(pkt));
    pkt.command = CMD_MSG;
    strncpy(pkt.sender, from, 31);
    strncpy(pkt.target, "ALL", 31);
    strncpy(pkt.payload, msg, 956);
    pkt.payload_len = (uint16_t)strlen(pkt.payload);

    /* Copiar fds bajo el mutex; enviar fuera para no bloquear otros hilos */
    int fds[MAX_CLIENTS];
    int count = 0;
    pthread_mutex_lock(&mutex_lista);
    for (int i = 0; i < num_clientes; i++) {
        if (lista[i].activo)
            fds[count++] = lista[i].sockfd;
    }
    pthread_mutex_unlock(&mutex_lista);

    for (int i = 0; i < count; i++)
        enviar_pkt(fds[i], &pkt);
}

/* Elimina al cliente de la lista (debe llamarse con mutex tomado) */
static void remover_cliente_locked(const char *username)
{
    for (int i = 0; i < num_clientes; i++) {
        if (lista[i].activo && strcmp(lista[i].username, username) == 0) {
            lista[i].activo = 0;
            close(lista[i].sockfd);
            /* Compactar lista */
            lista[i] = lista[num_clientes - 1];
            num_clientes--;
            break;
        }
    }
}

/* ─────────────────────────────────────────────
   Thread de inactividad (corre cada 10 s)
   ───────────────────────────────────────────── */
static void *inactivity_thread(void *arg)
{
    (void)arg;
    while (1) {
        sleep(10);
        time_t now = time(NULL);

        /* Recopilar los fd e info de los que pasaron a INACTIVE bajo el mutex */
        int    fds[MAX_CLIENTS];
        char   nombres[MAX_CLIENTS][32];
        int    count = 0;

        pthread_mutex_lock(&mutex_lista);
        for (int i = 0; i < num_clientes; i++) {
            if (!lista[i].activo) continue;
            if (strcmp(lista[i].status, STATUS_INACTIVO) == 0) continue;

            double diff = difftime(now, lista[i].ultimo_mensaje);
            if (diff >= INACTIVITY_TIMEOUT) {
                strncpy(lista[i].status, STATUS_INACTIVO, 15);
                fds[count]    = lista[i].sockfd;
                strncpy(nombres[count], lista[i].username, 31);
                nombres[count][31] = '\0';
                count++;
            }
        }
        pthread_mutex_unlock(&mutex_lista);

        /* Notificar fuera del mutex para no bloquear otros hilos */
        for (int i = 0; i < count; i++) {
            ChatPacket pkt;
            memset(&pkt, 0, sizeof(pkt));
            pkt.command = CMD_MSG;
            strncpy(pkt.sender, "SERVER", 31);
            strncpy(pkt.target, nombres[i], 31);
            strncpy(pkt.payload, "Tu status cambió a INACTIVE", 956);
            pkt.payload_len = (uint16_t)strlen(pkt.payload);
            enviar_pkt(fds[i], &pkt);
            printf("[INACTIVITY] %s → INACTIVE\n", nombres[i]);
        }
    }
    return NULL;
}

/* ─────────────────────────────────────────────
   Thread por cliente
   ───────────────────────────────────────────── */
typedef struct {
    int  sockfd;
    char ip[INET_ADDRSTRLEN];
} ThreadArg;

static void *handle_client(void *arg)
{
    ThreadArg ta   = *(ThreadArg *)arg;
    free(arg);

    int  fd        = ta.sockfd;
    char ip[INET_ADDRSTRLEN];
    strncpy(ip, ta.ip, INET_ADDRSTRLEN - 1);

    char username[32] = {0};
    int  registered   = 0;

    ChatPacket pkt;

    while (1) {
        ssize_t n = recv(fd, &pkt, sizeof(pkt), MSG_WAITALL);
        if (n <= 0) {
            /* Desconexión abrupta */
            if (registered) {
                printf("[DISCONNECT-ABRUPTO] %s\n", username);
                broadcast_disconnect(username);
                pthread_mutex_lock(&mutex_lista);
                remover_cliente_locked(username);
                pthread_mutex_unlock(&mutex_lista);
            }
            close(fd);
            return NULL;
        }

        /* Actualizar timestamp de último mensaje */
        if (registered) {
            pthread_mutex_lock(&mutex_lista);
            for (int i = 0; i < num_clientes; i++) {
                if (lista[i].activo && strcmp(lista[i].username, username) == 0) {
                    lista[i].ultimo_mensaje = time(NULL);
                    /* Si estaba INACTIVE, volver a ACTIVE */
                    if (strcmp(lista[i].status, STATUS_INACTIVO) == 0) {
                        strncpy(lista[i].status, STATUS_ACTIVO, 15);
                    }
                    break;
                }
            }
            pthread_mutex_unlock(&mutex_lista);
        }

        /* ── Dispatch ── */
        switch (pkt.command) {

        /* ── REGISTER ── */
        case CMD_REGISTER: {
            char req_user[33] = {0};
            strncpy(req_user, pkt.sender, 32);

            if (registered) {
                send_error(fd, req_user, "Ya estás registrado");
                break;
            }

            pthread_mutex_lock(&mutex_lista);

            /* Verificar duplicado de nombre o IP */
            int dup = 0;
            for (int i = 0; i < num_clientes; i++) {
                if (!lista[i].activo) continue;
                if (strcmp(lista[i].username, req_user) == 0 ||
                    strcmp(lista[i].ip, ip) == 0) {
                    dup = 1;
                    break;
                }
            }

            if (dup || num_clientes >= MAX_CLIENTS) {
                pthread_mutex_unlock(&mutex_lista);
                send_error(fd, req_user, "Usuario ya existe o IP duplicada");
                close(fd);
                return NULL;
            }

            /* Registrar */
            strncpy(lista[num_clientes].username, req_user, 31);
            strncpy(lista[num_clientes].ip,       ip,       INET_ADDRSTRLEN - 1);
            strncpy(lista[num_clientes].status,   STATUS_ACTIVO, 15);
            lista[num_clientes].sockfd         = fd;
            lista[num_clientes].activo         = 1;
            lista[num_clientes].ultimo_mensaje = time(NULL);
            num_clientes++;

            strncpy(username, req_user, 31);
            registered = 1;

            pthread_mutex_unlock(&mutex_lista);

            char welcome[128];
            snprintf(welcome, sizeof(welcome), "Bienvenido %s", username);
            send_ok(fd, username, welcome);
            printf("[REGISTER] %s desde %s\n", username, ip);
            break;
        }

        /* ── BROADCAST ── */
        case CMD_BROADCAST: {
            if (!registered) { send_error(fd, "?", "No registrado"); break; }
            printf("[BROADCAST] %s: %s\n", username, pkt.payload);
            broadcast_msg(username, pkt.payload);
            break;
        }

        /* ── DIRECT ── */
        case CMD_DIRECT: {
            if (!registered) { send_error(fd, "?", "No registrado"); break; }

            char dest[33] = {0};
            strncpy(dest, pkt.target, 32);

            pthread_mutex_lock(&mutex_lista);
            int dest_fd = -1;
            for (int i = 0; i < num_clientes; i++) {
                if (lista[i].activo && strcmp(lista[i].username, dest) == 0) {
                    dest_fd = lista[i].sockfd;
                    break;
                }
            }
            pthread_mutex_unlock(&mutex_lista);

            if (dest_fd == -1) {
                send_error(fd, username, "Destinatario no conectado");
                break;
            }

            ChatPacket fwd;
            memset(&fwd, 0, sizeof(fwd));
            fwd.command = CMD_MSG;
            strncpy(fwd.sender, username, 31);
            strncpy(fwd.target, dest, 31);
            strncpy(fwd.payload, pkt.payload, 956);
            fwd.payload_len = (uint16_t)strlen(fwd.payload);
            enviar_pkt(dest_fd, &fwd);
            printf("[DIRECT] %s → %s: %s\n", username, dest, pkt.payload);
            break;
        }

        /* ── LIST ── */
        case CMD_LIST: {
            if (!registered) { send_error(fd, "?", "No registrado"); break; }

            char list_buf[957] = {0};
            pthread_mutex_lock(&mutex_lista);
            for (int i = 0; i < num_clientes; i++) {
                if (!lista[i].activo) continue;
                char entry[64];
                snprintf(entry, sizeof(entry), "%s,%s;",
                         lista[i].username, lista[i].status);
                strncat(list_buf, entry, sizeof(list_buf) - strlen(list_buf) - 1);
            }
            pthread_mutex_unlock(&mutex_lista);

            ChatPacket resp;
            memset(&resp, 0, sizeof(resp));
            resp.command = CMD_USER_LIST;
            strncpy(resp.sender, "SERVER", 31);
            strncpy(resp.target, username, 31);
            strncpy(resp.payload, list_buf, 956);
            resp.payload_len = (uint16_t)strlen(resp.payload);
            enviar_pkt(fd, &resp);
            break;
        }

        /* ── INFO ── */
        case CMD_INFO: {
            if (!registered) { send_error(fd, "?", "No registrado"); break; }

            char req_target[33] = {0};
            strncpy(req_target, pkt.target, 32);

            pthread_mutex_lock(&mutex_lista);
            char found_ip[INET_ADDRSTRLEN] = {0};
            char found_st[16]              = {0};
            for (int i = 0; i < num_clientes; i++) {
                if (lista[i].activo &&
                    strcmp(lista[i].username, req_target) == 0) {
                    strncpy(found_ip, lista[i].ip,     sizeof(found_ip) - 1);
                    strncpy(found_st, lista[i].status, sizeof(found_st) - 1);
                    break;
                }
            }
            pthread_mutex_unlock(&mutex_lista);

            if (found_ip[0] == '\0') {
                send_error(fd, username, "Usuario no conectado");
                break;
            }

            ChatPacket resp;
            memset(&resp, 0, sizeof(resp));
            resp.command = CMD_USER_INFO;
            strncpy(resp.sender, "SERVER", 31);
            strncpy(resp.target, username, 31);
            snprintf(resp.payload, 956, "%s,%s", found_ip, found_st);
            resp.payload_len = (uint16_t)strlen(resp.payload);
            enviar_pkt(fd, &resp);
            break;
        }

        /* ── STATUS ── */
        case CMD_STATUS: {
            if (!registered) { send_error(fd, "?", "No registrado"); break; }

            /* Validar valor */
            if (strcmp(pkt.payload, STATUS_ACTIVO)   != 0 &&
                strcmp(pkt.payload, STATUS_OCUPADO)   != 0 &&
                strcmp(pkt.payload, STATUS_INACTIVO)  != 0) {
                send_error(fd, username, "Status inválido. Usa ACTIVE, BUSY o INACTIVE");
                break;
            }

            pthread_mutex_lock(&mutex_lista);
            for (int i = 0; i < num_clientes; i++) {
                if (lista[i].activo && strcmp(lista[i].username, username) == 0) {
                    strncpy(lista[i].status, pkt.payload, 15);
                    break;
                }
            }
            pthread_mutex_unlock(&mutex_lista);

            send_ok(fd, username, pkt.payload);
            printf("[STATUS] %s → %s\n", username, pkt.payload);
            break;
        }

        /* ── LOGOUT ── */
        case CMD_LOGOUT: {
            if (!registered) { close(fd); return NULL; }
            printf("[LOGOUT] %s\n", username);
            send_ok(fd, username, "Hasta luego");
            broadcast_disconnect(username);
            pthread_mutex_lock(&mutex_lista);
            remover_cliente_locked(username);
            pthread_mutex_unlock(&mutex_lista);
            close(fd);
            return NULL;
        }

        default:
            if (registered)
                send_error(fd, username, "Comando desconocido");
            break;
        }
    }
    return NULL;
}

/* ─────────────────────────────────────────────
   Main
   ───────────────────────────────────────────── */
int main(int argc, char *argv[])
{
    if (argc != 2) {
        fprintf(stderr, "Uso: %s <puerto>\n", argv[0]);
        return 1;
    }

    int port = atoi(argv[1]);
    if (port <= 0 || port > 65535) {
        fprintf(stderr, "Puerto inválido: %s\n", argv[1]);
        return 1;
    }

    /* Ignorar SIGPIPE para no morir cuando el cliente cierra la conexión */
    signal(SIGPIPE, SIG_IGN);

    int server_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (server_fd < 0) { perror("socket"); return 1; }

    int opt = 1;
    setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    struct sockaddr_in addr = {0};
    addr.sin_family      = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port        = htons((uint16_t)port);

    if (bind(server_fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        perror("bind"); return 1;
    }
    if (listen(server_fd, 10) < 0) {
        perror("listen"); return 1;
    }

    printf("Servidor escuchando en puerto %d...\n", port);

    /* Thread de inactividad */
    pthread_t inact_tid;
    pthread_create(&inact_tid, NULL, inactivity_thread, NULL);
    pthread_detach(inact_tid);

    while (1) {
        struct sockaddr_in client_addr;
        socklen_t addr_len = sizeof(client_addr);
        int client_fd = accept(server_fd,
                               (struct sockaddr *)&client_addr,
                               &addr_len);
        if (client_fd < 0) { perror("accept"); continue; }

        char client_ip[INET_ADDRSTRLEN];
        inet_ntop(AF_INET, &client_addr.sin_addr,
                  client_ip, sizeof(client_ip));
        printf("[CONNECT] Nueva conexión desde %s\n", client_ip);

        ThreadArg *ta = malloc(sizeof(ThreadArg));
        ta->sockfd = client_fd;
        strncpy(ta->ip, client_ip, INET_ADDRSTRLEN - 1);

        pthread_t tid;
        pthread_create(&tid, NULL, handle_client, ta);
        pthread_detach(tid);
    }

    close(server_fd);
    return 0;
}
