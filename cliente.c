/*
 * cliente.c — Chat Client
 * Universidad del Valle de Guatemala · Sistemas Operativos 2026
 *
 * Compilar: gcc -Wall -o cliente cliente.c -lpthread
 * Ejecutar: ./cliente <username> <IP_servidor> <puerto>
 *
 * Comandos disponibles:
 *   /broadcast <msg>           — Envía mensaje a todos
 *   /msg <usuario> <mensaje>   — Mensaje directo
 *   /status <ACTIVE|BUSY|INACTIVE>
 *   /list                      — Lista de usuarios conectados
 *   /info <usuario>            — Info de un usuario
 *   /help                      — Ayuda
 *   /exit                      — Salir
 *   <mensaje>                  — Equivalente a /broadcast (atajo)
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <pthread.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <signal.h>

#include "protocolo.h"

static int    sockfd   = -1;
static char   myuser[32] = {0};
static char   mystatus[16] = "ACTIVE";
static volatile int running = 1;

/* ─────────────────────────────────────────────
   Helpers de envío
   ───────────────────────────────────────────── */

static int enviar_pkt(ChatPacket *pkt)
{
    size_t  total   = sizeof(ChatPacket);
    size_t  enviado = 0;
    char   *ptr     = (char *)pkt;

    while (enviado < total) {
        ssize_t n = send(sockfd, ptr + enviado, total - enviado, 0);
        if (n <= 0) return -1;
        enviado += (size_t)n;
    }
    return 0;
}

static void cmd_broadcast(const char *msg)
{
    ChatPacket pkt;
    memset(&pkt, 0, sizeof(pkt));
    pkt.command = CMD_BROADCAST;
    strncpy(pkt.sender, myuser, 31);
    strncpy(pkt.payload, msg, 956);
    pkt.payload_len = (uint16_t)strlen(msg);
    enviar_pkt(&pkt);
}

static void cmd_direct(const char *dest, const char *msg)
{
    ChatPacket pkt;
    memset(&pkt, 0, sizeof(pkt));
    pkt.command = CMD_DIRECT;
    strncpy(pkt.sender, myuser, 31);
    strncpy(pkt.target, dest, 31);
    strncpy(pkt.payload, msg, 956);
    pkt.payload_len = (uint16_t)strlen(msg);
    enviar_pkt(&pkt);
}

static void cmd_list(void)
{
    ChatPacket pkt;
    memset(&pkt, 0, sizeof(pkt));
    pkt.command = CMD_LIST;
    strncpy(pkt.sender, myuser, 31);
    enviar_pkt(&pkt);
}

static void cmd_info(const char *target)
{
    ChatPacket pkt;
    memset(&pkt, 0, sizeof(pkt));
    pkt.command = CMD_INFO;
    strncpy(pkt.sender, myuser, 31);
    strncpy(pkt.target, target, 31);
    enviar_pkt(&pkt);
}

static void cmd_status(const char *st)
{
    ChatPacket pkt;
    memset(&pkt, 0, sizeof(pkt));
    pkt.command = CMD_STATUS;
    strncpy(pkt.sender, myuser, 31);
    strncpy(pkt.payload, st, 956);
    pkt.payload_len = (uint16_t)strlen(st);
    enviar_pkt(&pkt);
}

static void cmd_logout(void)
{
    ChatPacket pkt;
    memset(&pkt, 0, sizeof(pkt));
    pkt.command = CMD_LOGOUT;
    strncpy(pkt.sender, myuser, 31);
    enviar_pkt(&pkt);
}

/* ─────────────────────────────────────────────
   Mostrar ayuda
   ───────────────────────────────────────────── */

static void show_help(void)
{
    printf("\n=== AYUDA ===\n");
    printf("  /broadcast <msg>             Envía mensaje a todos\n");
    printf("  /msg <usuario> <mensaje>     Mensaje directo privado\n");
    printf("  /status <ACTIVE|BUSY|INACTIVE>\n");
    printf("  /list                        Lista usuarios conectados\n");
    printf("  /info <usuario>              Info de un usuario\n");
    printf("  /help                        Muestra esta ayuda\n");
    printf("  /exit                        Salir del chat\n");
    printf("  <mensaje>                    Atajo para /broadcast\n");
    printf("=============\n\n");
}

/* ─────────────────────────────────────────────
   Thread receptor (escucha mensajes del servidor)
   ───────────────────────────────────────────── */

static void print_msg(ChatPacket *pkt)
{
    switch (pkt->command) {

    case CMD_OK:
        printf("[OK] %s\n", pkt->payload);
        /* Si el servidor confirmó cambio de status, actualizarlo localmente */
        if (strcmp(pkt->payload, "ACTIVE")   == 0 ||
            strcmp(pkt->payload, "BUSY")     == 0 ||
            strcmp(pkt->payload, "INACTIVE") == 0) {
            strncpy(mystatus, pkt->payload, 15);
            printf("[STATUS] Tu status es ahora: %s\n", mystatus);
        }
        break;

    case CMD_ERROR:
        printf("[ERROR] %s\n", pkt->payload);
        break;

    case CMD_MSG:
        if (strcmp(pkt->target, "ALL") == 0)
            printf("[BROADCAST] %s: %s\n", pkt->sender, pkt->payload);
        else
            printf("[PRIVADO] %s → %s: %s\n",
                   pkt->sender, pkt->target, pkt->payload);

        /* El servidor también nos notifica cambio de status a INACTIVE */
        if (strcmp(pkt->sender, "SERVER") == 0 &&
            strstr(pkt->payload, "INACTIVE") != NULL) {
            strncpy(mystatus, "INACTIVE", 15);
        }
        break;

    case CMD_USER_LIST: {
        printf("\n=== USUARIOS CONECTADOS ===\n");
        /* Formato: "alice,ACTIVE;bob,BUSY;" */
        char buf[957];
        strncpy(buf, pkt->payload, 956);
        char *token = strtok(buf, ";");
        while (token) {
            char *comma = strchr(token, ',');
            if (comma) {
                *comma = '\0';
                printf("  %-20s  [%s]\n", token, comma + 1);
            }
            token = strtok(NULL, ";");
        }
        printf("===========================\n\n");
        break;
    }

    case CMD_USER_INFO:
        /* Formato: "IP,STATUS" */
        printf("[INFO] %s → IP: %s\n",
               pkt->target[0] ? pkt->target : "?",
               pkt->payload);
        break;

    case CMD_DISCONNECTED:
        printf("[SISTEMA] %s se desconectó\n", pkt->payload);
        break;

    default:
        printf("[?] Paquete desconocido cmd=%d\n", pkt->command);
        break;
    }

    fflush(stdout);
}

static void *recv_thread(void *arg)
{
    (void)arg;
    ChatPacket pkt;

    while (running) {
        ssize_t n = recv(sockfd, &pkt, sizeof(pkt), MSG_WAITALL);
        if (n <= 0) {
            if (running)
                printf("\n[SISTEMA] Conexión con el servidor perdida.\n");
            running = 0;
            break;
        }
        print_msg(&pkt);
        printf("[%s@chat]> ", myuser);
        fflush(stdout);
    }
    return NULL;
}

/* ─────────────────────────────────────────────
   Procesamiento de comandos de usuario
   ───────────────────────────────────────────── */

static void process_input(char *line)
{
    /* Eliminar \n al final */
    size_t len = strlen(line);
    if (len > 0 && line[len - 1] == '\n')
        line[--len] = '\0';
    if (len == 0) return;

    if (strncmp(line, "/broadcast ", 11) == 0) {
        cmd_broadcast(line + 11);

    } else if (strncmp(line, "/msg ", 5) == 0) {
        char *rest = line + 5;
        char *space = strchr(rest, ' ');
        if (!space) {
            printf("[ERROR] Uso: /msg <usuario> <mensaje>\n");
            return;
        }
        *space = '\0';
        cmd_direct(rest, space + 1);

    } else if (strncmp(line, "/status ", 8) == 0) {
        char *st = line + 8;
        if (strcmp(st, "ACTIVE")   != 0 &&
            strcmp(st, "BUSY")     != 0 &&
            strcmp(st, "INACTIVE") != 0) {
            printf("[ERROR] Status válidos: ACTIVE, BUSY, INACTIVE\n");
            return;
        }
        cmd_status(st);

    } else if (strcmp(line, "/list") == 0) {
        cmd_list();

    } else if (strncmp(line, "/info ", 6) == 0) {
        cmd_info(line + 6);

    } else if (strcmp(line, "/help") == 0) {
        show_help();

    } else if (strcmp(line, "/exit") == 0) {
        cmd_logout();
        usleep(200000);  /* 200 ms: da tiempo al hilo receptor para mostrar CMD_OK */
        running = 0;

    } else if (line[0] == '/') {
        printf("[ERROR] Comando desconocido. Escribe /help para ver los disponibles.\n");

    } else {
        /* Atajo: texto sin / → broadcast */
        cmd_broadcast(line);
    }
}

/* ─────────────────────────────────────────────
   Main
   ───────────────────────────────────────────── */

int main(int argc, char *argv[])
{
    if (argc != 4) {
        fprintf(stderr, "Uso: %s <username> <IP_servidor> <puerto>\n", argv[0]);
        return 1;
    }

    strncpy(myuser, argv[1], 31);
    const char *server_ip   = argv[2];
    int         server_port = atoi(argv[3]);

    if (server_port <= 0 || server_port > 65535) {
        fprintf(stderr, "Puerto inválido: %s\n", argv[3]);
        return 1;
    }

    /* Ignorar SIGPIPE */
    signal(SIGPIPE, SIG_IGN);

    /* Crear socket */
    sockfd = socket(AF_INET, SOCK_STREAM, 0);
    if (sockfd < 0) { perror("socket"); return 1; }

    struct sockaddr_in serv_addr = {0};
    serv_addr.sin_family = AF_INET;
    serv_addr.sin_port   = htons((uint16_t)server_port);

    if (inet_pton(AF_INET, server_ip, &serv_addr.sin_addr) <= 0) {
        fprintf(stderr, "IP inválida: %s\n", server_ip);
        return 1;
    }

    printf("Conectando a %s:%d...\n", server_ip, server_port);
    if (connect(sockfd, (struct sockaddr *)&serv_addr, sizeof(serv_addr)) < 0) {
        perror("connect");
        return 1;
    }
    printf("Conectado. Registrando usuario '%s'...\n", myuser);

    /* Enviar CMD_REGISTER */
    ChatPacket reg;
    memset(&reg, 0, sizeof(reg));
    reg.command = CMD_REGISTER;
    strncpy(reg.sender,  myuser, 31);
    strncpy(reg.payload, myuser, 956);
    reg.payload_len = (uint16_t)strlen(myuser);
    send(sockfd, &reg, sizeof(reg), 0);

    /* Esperar respuesta de registro */
    ChatPacket resp;
    ssize_t n = recv(sockfd, &resp, sizeof(resp), MSG_WAITALL);
    if (n <= 0 || resp.command == CMD_ERROR) {
        printf("[ERROR] Registro fallido: %s\n",
               n > 0 ? resp.payload : "sin respuesta");
        close(sockfd);
        return 1;
    }

    printf("[OK] %s\n", resp.payload);
    show_help();

    /* Iniciar thread receptor */
    pthread_t rtid;
    pthread_create(&rtid, NULL, recv_thread, NULL);
    pthread_detach(rtid);

    /* Loop de entrada del usuario */
    char line[1024];
    printf("[%s@chat]> ", myuser);
    fflush(stdout);

    while (running && fgets(line, sizeof(line), stdin)) {
        if (!running) break;
        process_input(line);
        if (running) {
            printf("[%s@chat]> ", myuser);
            fflush(stdout);
        }
    }

    running = 0;
    close(sockfd);
    printf("Desconectado. ¡Hasta luego!\n");
    return 0;
}
