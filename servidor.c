/*
 * servidor.c — Árbitro del Parchís
 *
 * Cubre:
 *  - fork() para 4 procesos jugadores                    [15 pts]
 *  - Mutex por casilla + semáforos pasillo/meta           [20 pts]
 *  - Pipes padre-hijo + cola de mensajes eventos          [20 pts]
 *  - Sockets TCP árbitro <-> jugadores                    [15 pts]
 *  - Memoria compartida shmget/shmat                      [15 pts]
 *  - Scheduler Round Robin con prioridades dinámicas      [10 pts]
 *  - Limpieza de recursos, sin deadlocks                  [ 5 pts]
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <pthread.h>
#include <semaphore.h>
#include <sys/types.h>
#include <sys/ipc.h>
#include <sys/shm.h>
#include <sys/msg.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <sys/select.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <time.h>
#include <errno.h>
#include <signal.h>

/* ═══════════════════════════════════════════════════════════════
 * CONSTANTES Y ESTRUCTURAS
 * ═══════════════════════════════════════════════════════════════ */
#define NUM_JUGADORES       4
#define FICHAS_POR_JUGADOR  4
#define CASILLAS_CAMINO     68
#define CASILLAS_PASILLO    8
#define POS_BASE            -1
#define POS_META            100
#define DADO_MAX            6
#define NUM_SEGURAS         8

static const int CASILLAS_SEGURAS[NUM_SEGURAS] = {5,12,17,22,29,34,39,46};

#define COLOR_ROJO      0
#define COLOR_VERDE     1
#define COLOR_AZUL      2
#define COLOR_AMARILLO  3

static const char *NOMBRE_COLOR[NUM_JUGADORES] = {"Rojo","Verde","Azul","Amarillo"};
static const char *ANSI_COLOR[NUM_JUGADORES]   = {"\033[1;31m","\033[1;32m","\033[1;34m","\033[1;33m"};
#define ANSI_RESET "\033[0m"

typedef struct {
    int color, id, posicion, en_meta, en_pasillo, pos_pasillo;
} Ficha;

typedef struct {
    Ficha fichas[NUM_JUGADORES][FICHAS_POR_JUGADOR];
    int   turno_actual, dado_valor, ganador;
    int   fichas_en_meta[NUM_JUGADORES];
    int   juego_terminado;
    pthread_mutex_t mutex_casilla[CASILLAS_CAMINO];
    sem_t           sem_pasillo[NUM_JUGADORES];
    sem_t           sem_meta;
    pthread_mutex_t mutex_tablero;
} Tablero;

#define SHM_KEY      0x1234
#define MSG_KEY      0x5678
#define PUERTO_BASE  9000

#define MTYPE_COMIDA      2L
#define MTYPE_MOVIMIENTO  3L

typedef struct {
    long tipo;
    int  color_origen, color_destino, ficha_id, posicion;
} MensajeJuego;

#define CMD_LANZAR_DADO  10
#define CMD_ESPERAR      12
#define CMD_GANASTE      13
#define CMD_ESTADISTICAS 14
#define CMD_ACK          15

typedef struct {
    int comando, color, ficha_id, dado, posicion_nueva;
} MensajeSocket;

typedef struct {
    int color, fichas_comidas, movimientos, dados_lanzados;
} Estadisticas;

static inline int lanzar_dado(void) { return (rand() % DADO_MAX) + 1; }

/* ═══════════════════════════════════════════════════════════════
 * VARIABLES GLOBALES
 * ═══════════════════════════════════════════════════════════════ */
static int      shmid;
static Tablero *tablero;
static int      msgid;
static int      pipe_fd[NUM_JUGADORES][2];
static int      sock_servidor;
static int      sock_cliente[NUM_JUGADORES];
static pid_t    pids[NUM_JUGADORES];

#define QUANTUM_BASE  2
#define QUANTUM_BONUS 1

/* ═══════════════════════════════════════════════════════════════
 * PROTOTIPOS
 * ═══════════════════════════════════════════════════════════════ */
static void inicializar_shm(void);
static void inicializar_ipc(void);
static void lanzar_jugadores(void);
static void bucle_arbitro(void);
static void recoger_estadisticas(void);
static void limpiar_recursos(void);
static void mostrar_tablero(void);
static void imprimir_banner(void);
static int  calcular_quantum(int color);
static void enviar_cmd(int color, int cmd, int dado);
static void esperar_ack(int color);

/* ═══════════════════════════════════════════════════════════════
 * MAIN
 * ═══════════════════════════════════════════════════════════════ */
int main(void) {
    srand((unsigned)time(NULL));
    imprimir_banner();
    inicializar_shm();
    inicializar_ipc();
    lanzar_jugadores();
    bucle_arbitro();
    recoger_estadisticas();
    limpiar_recursos();
    return 0;
}

/* ═══════════════════════════════════════════════════════════════
 * MEMORIA COMPARTIDA  [15 pts]
 * ═══════════════════════════════════════════════════════════════ */
static void inicializar_shm(void) {
    shmid = shmget(SHM_KEY, sizeof(Tablero), IPC_CREAT | 0666);
    if (shmid < 0) { perror("shmget"); exit(1); }

    tablero = (Tablero *)shmat(shmid, NULL, 0);
    if (tablero == (void *)-1) { perror("shmat"); exit(1); }

    memset(tablero, 0, sizeof(Tablero));
    tablero->turno_actual    = COLOR_ROJO;
    tablero->ganador         = -1;
    tablero->juego_terminado = 0;

    for (int c = 0; c < NUM_JUGADORES; c++) {
        tablero->fichas_en_meta[c] = 0;
        for (int f = 0; f < FICHAS_POR_JUGADOR; f++) {
            tablero->fichas[c][f].color       = c;
            tablero->fichas[c][f].id          = f;
            tablero->fichas[c][f].posicion    = POS_BASE;
            tablero->fichas[c][f].en_meta     = 0;
            tablero->fichas[c][f].en_pasillo  = 0;
            tablero->fichas[c][f].pos_pasillo = 0;
        }
    }

    pthread_mutexattr_t mattr;
    pthread_mutexattr_init(&mattr);
    pthread_mutexattr_setpshared(&mattr, PTHREAD_PROCESS_SHARED);
    for (int i = 0; i < CASILLAS_CAMINO; i++)
        pthread_mutex_init(&tablero->mutex_casilla[i], &mattr);
    pthread_mutex_init(&tablero->mutex_tablero, &mattr);
    pthread_mutexattr_destroy(&mattr);

    sem_init(&tablero->sem_meta, 1, 4);
    for (int c = 0; c < NUM_JUGADORES; c++)
        sem_init(&tablero->sem_pasillo[c], 1, 1);

    printf("[Árbitro] Memoria compartida lista (shmid=%d)\n", shmid);
}

/* ═══════════════════════════════════════════════════════════════
 * IPC: cola de mensajes + pipes + socket  [20 + 15 pts]
 * ═══════════════════════════════════════════════════════════════ */
static void inicializar_ipc(void) {
    msgid = msgget(MSG_KEY, IPC_CREAT | 0666);
    if (msgid < 0) { perror("msgget"); exit(1); }

    for (int c = 0; c < NUM_JUGADORES; c++)
        if (pipe(pipe_fd[c]) < 0) { perror("pipe"); exit(1); }

    struct sockaddr_in addr;
    sock_servidor = socket(AF_INET, SOCK_STREAM, 0);
    if (sock_servidor < 0) { perror("socket"); exit(1); }

    int opt = 1;
    setsockopt(sock_servidor, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
    memset(&addr, 0, sizeof(addr));
    addr.sin_family      = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port        = htons(PUERTO_BASE);

    if (bind(sock_servidor, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        perror("bind"); exit(1);
    }
    listen(sock_servidor, NUM_JUGADORES);
    printf("[Árbitro] Socket en puerto %d\n", PUERTO_BASE);
}

/* ═══════════════════════════════════════════════════════════════
 * FORK DE JUGADORES  [15 pts]
 * ═══════════════════════════════════════════════════════════════ */
static void lanzar_jugadores(void) {
    for (int c = 0; c < NUM_JUGADORES; c++) {
        pid_t pid = fork();
        if (pid < 0) { perror("fork"); exit(1); }

        if (pid == 0) {
            for (int i = 0; i < NUM_JUGADORES; i++) {
                close(pipe_fd[i][0]);
                if (i != c) close(pipe_fd[i][1]);
            }
            close(sock_servidor);
            char sc[4], sp[8];
            snprintf(sc, sizeof(sc), "%d", c);
            snprintf(sp, sizeof(sp), "%d", pipe_fd[c][1]);
            execl("./cliente", "./cliente", sc, sp, NULL);
            perror("execl");
            exit(1);
        }

        pids[c] = pid;
        close(pipe_fd[c][1]);
        printf("[Árbitro] Jugador %s lanzado (PID=%d)\n", NOMBRE_COLOR[c], pid);
    }

    printf("[Árbitro] Esperando conexiones...\n");
    for (int i = 0; i < NUM_JUGADORES; i++) {
        struct sockaddr_in ca;
        socklen_t len = sizeof(ca);
        int fd = accept(sock_servidor, (struct sockaddr *)&ca, &len);
        if (fd < 0) { perror("accept"); exit(1); }
        MensajeSocket msg;
        recv(fd, &msg, sizeof(msg), 0);
        sock_cliente[msg.color] = fd;
        printf("[Árbitro] %s conectado\n", NOMBRE_COLOR[msg.color]);
    }
    printf("[Árbitro] ¡Todos listos! Comienza el juego.\n\n");
}

/* ═══════════════════════════════════════════════════════════════
 * SCHEDULER ROUND ROBIN CON PRIORIDADES DINÁMICAS  [10 pts]
 * ═══════════════════════════════════════════════════════════════ */
static int calcular_quantum(int color) {
    int q = QUANTUM_BASE;
    for (int f = 0; f < FICHAS_POR_JUGADOR; f++)
        if (tablero->fichas[color][f].en_pasillo) { q += QUANTUM_BONUS; break; }
    return q;
}

static void enviar_cmd(int color, int cmd, int dado) {
    MensajeSocket m = {cmd, color, 0, dado, 0};
    send(sock_cliente[color], &m, sizeof(m), 0);
}

static void esperar_ack(int color) {
    fd_set fds;
    struct timeval tv = {3, 0};
    FD_ZERO(&fds);
    FD_SET(sock_cliente[color], &fds);
    if (select(sock_cliente[color] + 1, &fds, NULL, NULL, &tv) <= 0) return;

    MensajeSocket resp;
    if (recv(sock_cliente[color], &resp, sizeof(resp), 0) <= 0) return;
    if (resp.comando == CMD_ESTADISTICAS) {
        tablero->ganador         = color;
        tablero->juego_terminado = 1;
    }
}

static void bucle_arbitro(void) {
    int turno = COLOR_ROJO;
    int ronda  = 0;

    while (!tablero->juego_terminado) {
        ronda++;
        int q = calcular_quantum(turno);

        printf("\n%s[Árbitro] Ronda %d — %s (quantum=%d)%s\n",
               ANSI_COLOR[turno], ronda, NOMBRE_COLOR[turno], q, ANSI_RESET);

        for (int i = 0; i < q && !tablero->juego_terminado; i++) {
            int dado = lanzar_dado();
            tablero->turno_actual = turno;
            tablero->dado_valor   = dado;
            printf("[Árbitro] %s → dado=%d\n", NOMBRE_COLOR[turno], dado);
            enviar_cmd(turno, CMD_LANZAR_DADO, dado);
            esperar_ack(turno);
            mostrar_tablero();
            usleep(300000);
        }

        for (int c = 0; c < NUM_JUGADORES; c++)
            if (c != turno) enviar_cmd(c, CMD_ESPERAR, 0);

        turno = (turno + 1) % NUM_JUGADORES;
    }

    printf("\n\033[1;37m╔══════════════════════════════╗\033[0m\n");
    printf("\033[1;37m║  🏆  GANADOR: %-14s  ║\033[0m\n", NOMBRE_COLOR[tablero->ganador]);
    printf("\033[1;37m╚══════════════════════════════╝\033[0m\n\n");

    for (int c = 0; c < NUM_JUGADORES; c++)
        enviar_cmd(c, CMD_GANASTE, tablero->ganador);
}

/* ═══════════════════════════════════════════════════════════════
 * ESTADÍSTICAS VIA PIPES + waitpid  [parte de 20 pts]
 * ═══════════════════════════════════════════════════════════════ */
static void recoger_estadisticas(void) {
    for (int c = 0; c < NUM_JUGADORES; c++) {
        Estadisticas est;
        if (read(pipe_fd[c][0], &est, sizeof(est)) == (ssize_t)sizeof(est))
            printf("[Stats] %-8s mov:%3d  comidas:%2d  dados:%3d\n",
                   NOMBRE_COLOR[est.color], est.movimientos,
                   est.fichas_comidas, est.dados_lanzados);
        close(pipe_fd[c][0]);
    }
    int st;
    for (int c = 0; c < NUM_JUGADORES; c++) {
        waitpid(pids[c], &st, 0);
        printf("[Árbitro] %s (PID=%d) exit=%d\n",
               NOMBRE_COLOR[c], pids[c], WEXITSTATUS(st));
    }
}

/* ═══════════════════════════════════════════════════════════════
 * LIMPIEZA DE RECURSOS IPC  [5 pts]
 * ═══════════════════════════════════════════════════════════════ */
static void limpiar_recursos(void) {
    for (int i = 0; i < CASILLAS_CAMINO; i++)
        pthread_mutex_destroy(&tablero->mutex_casilla[i]);
    pthread_mutex_destroy(&tablero->mutex_tablero);
    sem_destroy(&tablero->sem_meta);
    for (int c = 0; c < NUM_JUGADORES; c++) {
        sem_destroy(&tablero->sem_pasillo[c]);
        close(sock_cliente[c]);
    }
    shmdt(tablero);
    shmctl(shmid, IPC_RMID, NULL);
    msgctl(msgid, IPC_RMID, NULL);
    close(sock_servidor);
    printf("[Árbitro] Recursos IPC liberados.\n");
}

/* ═══════════════════════════════════════════════════════════════
 * ASCII ART DEL TABLERO
 * ═══════════════════════════════════════════════════════════════ */
static void mostrar_tablero(void) {
    printf("\n┌─────────────────────────────────────────────────────────────────────┐\n");
    printf("│  TABLERO  R=Rojo G=Verde A=Azul Y=Amarillo  .=libre  *=segura       │\n");
    printf("├─────────────────────────────────────────────────────────────────────┤\n│ ");

    char cas[CASILLAS_CAMINO];
    memset(cas, '.', CASILLAS_CAMINO);
    for (int i = 0; i < NUM_SEGURAS; i++) cas[CASILLAS_SEGURAS[i]] = '*';

    const char sym[NUM_JUGADORES] = {'R','G','A','Y'};
    for (int c = 0; c < NUM_JUGADORES; c++)
        for (int f = 0; f < FICHAS_POR_JUGADOR; f++) {
            int p = tablero->fichas[c][f].posicion;
            if (p >= 0 && p < CASILLAS_CAMINO && !tablero->fichas[c][f].en_pasillo)
                cas[p] = sym[c];
        }

    for (int i = 0; i < CASILLAS_CAMINO; i++) {
        if (i > 0 && i % 17 == 0) printf("\n│ ");
        printf("%c ", cas[i]);
    }
    printf("\n├─────────────────────────────────────────────────────────────────────┤\n");

    for (int c = 0; c < NUM_JUGADORES; c++) {
        printf("│ %s%-8s%s ", ANSI_COLOR[c], NOMBRE_COLOR[c], ANSI_RESET);
        for (int f = 0; f < FICHAS_POR_JUGADOR; f++) {
            Ficha *fi = &tablero->fichas[c][f];
            if      (fi->en_meta)              printf("[META]  ");
            else if (fi->posicion == POS_BASE) printf("[BASE]  ");
            else if (fi->en_pasillo)           printf("[P%d]    ", fi->pos_pasillo);
            else                               printf("[%3d]   ", fi->posicion);
        }
        printf("\n");
    }
    printf("└─────────────────────────────────────────────────────────────────────┘\n");
}

static void imprimir_banner(void) {
    printf("\033[1;36m");
    printf("╔═══════════════════════════════════════════════════╗\n");
    printf("║          P A R C H Í S   S I M U L A D O R       ║\n");
    printf("║     Procesos · Hilos · Sockets · Semáforos        ║\n");
    printf("╚═══════════════════════════════════════════════════╝\n");
    printf("\033[0m\n");
}
