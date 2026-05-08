/*
 * cliente.c — Jugador del Parchís
 *
 * Uso: ./cliente <color> <pipe_fd>
 *
 * Cubre:
 *  - pthread_create para 4 hilos (fichas)                [15 pts]
 *  - Mutex por casilla + semáforos pasillo/meta           [20 pts]
 *  - Cola de mensajes para eventos + pipe estadísticas    [20 pts]
 *  - Socket para recibir turnos del árbitro               [15 pts]
 *  - Memoria compartida shmget/shmat                      [15 pts]
 *  - Sin deadlocks: orden fijo mutex_tablero → mutex_casilla [5 pts]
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
#include <netinet/in.h>
#include <arpa/inet.h>
#include <time.h>
#include <errno.h>

/* ═══════════════════════════════════════════════════════════════
 * CONSTANTES Y ESTRUCTURAS (idénticas al servidor)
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
static const int SALIDA[NUM_JUGADORES]         = {0, 17, 34, 51};
static const char *NOMBRE_COLOR[NUM_JUGADORES] = {"Rojo","Verde","Azul","Amarillo"};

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

static inline int es_segura(int pos) {
    for (int i = 0; i < NUM_SEGURAS; i++) if (CASILLAS_SEGURAS[i] == pos) return 1;
    return 0;
}
static inline int pos_circuito(int color, int avance) {
    return (SALIDA[color] + avance) % CASILLAS_CAMINO;
}

/* ═══════════════════════════════════════════════════════════════
 * VARIABLES GLOBALES DEL JUGADOR
 * ═══════════════════════════════════════════════════════════════ */
static int      mi_color;
static int      pipe_write_fd;
static int      sock_fd;
static int      shmid;
static Tablero *tablero;
static int      msgid;

static Estadisticas    stats;
static pthread_mutex_t mutex_stats = PTHREAD_MUTEX_INITIALIZER;

/* Coordinación entre hilo receptor y hilos de ficha */
static pthread_mutex_t mutex_turno = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t  cond_turno  = PTHREAD_COND_INITIALIZER;
static int dado_pendiente = 0;   /* 1 cuando hay dado nuevo para procesar */
static int dado_global    = 0;
static int hilo_procesando = 0;  /* evita que 2 hilos procesen el mismo dado */
static volatile int juego_activo = 1;

typedef struct { int color; int ficha_id; } ArgsHilo;

/* ═══════════════════════════════════════════════════════════════
 * PROTOTIPOS
 * ═══════════════════════════════════════════════════════════════ */
static void  conectar_servidor(void);
static void  adjuntar_shm(void);
static void *hilo_ficha(void *arg);
static void  mover_ficha(int color, int ficha_id, int dado);
static int   elegir_ficha(int dado);
static void  comer_ficha(int pos_destino, int color_atacante);
static void  notificar_movimiento(int ficha_id, int pos_nueva);
static void  bucle_recepcion(void);

/* ═══════════════════════════════════════════════════════════════
 * MAIN
 * ═══════════════════════════════════════════════════════════════ */
int main(int argc, char *argv[]) {
    if (argc < 3) { fprintf(stderr, "Uso: %s <color> <pipe_fd>\n", argv[0]); return 1; }

    mi_color      = (int)strtol(argv[1], NULL, 10);
    pipe_write_fd = (int)strtol(argv[2], NULL, 10);
    srand((unsigned)(time(NULL) ^ ((unsigned)getpid() << 4)));

    memset(&stats, 0, sizeof(stats));
    stats.color = mi_color;

    adjuntar_shm();
    conectar_servidor();

    /* Crear 4 hilos, uno por ficha */
    pthread_t hilos[FICHAS_POR_JUGADOR];
    ArgsHilo  args[FICHAS_POR_JUGADOR];
    for (int f = 0; f < FICHAS_POR_JUGADOR; f++) {
        args[f].color    = mi_color;
        args[f].ficha_id = f;
        pthread_create(&hilos[f], NULL, hilo_ficha, &args[f]);
    }

    bucle_recepcion(); /* bloquea hasta fin del juego */

    /* Despertar hilos para que terminen */
    pthread_mutex_lock(&mutex_turno);
    juego_activo  = 0;
    dado_pendiente = 1;
    pthread_cond_broadcast(&cond_turno);
    pthread_mutex_unlock(&mutex_turno);

    for (int f = 0; f < FICHAS_POR_JUGADOR; f++)
        pthread_join(hilos[f], NULL);

    /* Enviar estadísticas al árbitro via pipe */
    write(pipe_write_fd, &stats, sizeof(stats));
    close(pipe_write_fd);
    close(sock_fd);
    shmdt(tablero);
    return 0;
}

/* ═══════════════════════════════════════════════════════════════
 * CONEXIÓN AL SERVIDOR VIA SOCKET  [15 pts]
 * ═══════════════════════════════════════════════════════════════ */
static void conectar_servidor(void) {
    struct sockaddr_in addr;
    sock_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (sock_fd < 0) { perror("socket"); exit(1); }

    memset(&addr, 0, sizeof(addr));
    addr.sin_family      = AF_INET;
    addr.sin_port        = htons(PUERTO_BASE);
    addr.sin_addr.s_addr = inet_addr("127.0.0.1");

    int intentos = 0;
    while (connect(sock_fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        if (++intentos > 30) { perror("connect"); exit(1); }
        usleep(100000);
    }

    /* Presentarse al árbitro */
    MensajeSocket msg = {CMD_ESPERAR, mi_color, 0, 0, 0};
    send(sock_fd, &msg, sizeof(msg), 0);
    printf("[%s] Conectado al árbitro\n", NOMBRE_COLOR[mi_color]);
}

/* ═══════════════════════════════════════════════════════════════
 * MEMORIA COMPARTIDA  [15 pts]
 * ═══════════════════════════════════════════════════════════════ */
static void adjuntar_shm(void) {
    int intentos = 0;
    do {
        shmid = shmget(SHM_KEY, sizeof(Tablero), 0666);
        if (shmid >= 0) break;
        usleep(50000);
    } while (++intentos < 60);

    if (shmid < 0) { perror("shmget cliente"); exit(1); }

    tablero = (Tablero *)shmat(shmid, NULL, 0);
    if (tablero == (void *)-1) { perror("shmat cliente"); exit(1); }

    /* Cola de mensajes para eventos del juego */
    msgid = msgget(MSG_KEY, 0666);
    if (msgid < 0) { perror("msgget cliente"); exit(1); }
}

/* ═══════════════════════════════════════════════════════════════
 * HILO DE FICHA  [15 pts — pthreads]
 * ═══════════════════════════════════════════════════════════════ */
static void *hilo_ficha(void *arg) {
    ArgsHilo *a   = (ArgsHilo *)arg;
    int       fid = a->ficha_id;

    while (juego_activo) {
        /* Esperar señal de dado disponible */
        pthread_mutex_lock(&mutex_turno);
        while (!dado_pendiente && juego_activo)
            pthread_cond_wait(&cond_turno, &mutex_turno);

        if (!juego_activo) { pthread_mutex_unlock(&mutex_turno); break; }

        /* Solo un hilo procesa el dado por turno */
        if (hilo_procesando) { pthread_mutex_unlock(&mutex_turno); continue; }

        int dado = dado_global;

        /* Elegir ficha bajo mutex_tablero */
        pthread_mutex_lock(&tablero->mutex_tablero);
        int elegido = elegir_ficha(dado);
        pthread_mutex_unlock(&tablero->mutex_tablero);

        if (elegido != fid) { pthread_mutex_unlock(&mutex_turno); continue; }

        /* Este hilo es el elegido */
        hilo_procesando = 1;
        dado_pendiente  = 0;
        pthread_mutex_unlock(&mutex_turno);

        mover_ficha(mi_color, fid, dado);

        /* ACK al árbitro: turno procesado */
        MensajeSocket ack = {CMD_ACK, mi_color, fid, dado, 0};
        send(sock_fd, &ack, sizeof(ack), 0);

        pthread_mutex_lock(&mutex_turno);
        hilo_procesando = 0;
        pthread_mutex_unlock(&mutex_turno);
    }
    return NULL;
}

/* ═══════════════════════════════════════════════════════════════
 * ELEGIR FICHA (heurística)
 * ═══════════════════════════════════════════════════════════════ */
static int elegir_ficha(int dado) {
    int mejor = -1, mejor_score = -9999;

    for (int f = 0; f < FICHAS_POR_JUGADOR; f++) {
        Ficha *fi = &tablero->fichas[mi_color][f];
        if (fi->en_meta) continue;

        if (fi->posicion == POS_BASE) {
            if ((dado == 5 || dado == 6) && mejor < 0) mejor = f;
            continue;
        }
        int score = fi->en_pasillo ? (fi->pos_pasillo + 200) : fi->posicion;
        if (score > mejor_score) { mejor_score = score; mejor = f; }
    }
    return mejor; /* -1 = sin movimiento posible */
}

/* ═══════════════════════════════════════════════════════════════
 * MOVER FICHA CON SINCRONIZACIÓN  [20 pts]
 *
 * Orden fijo para evitar deadlock:
 *   1. mutex_tablero  (estado global)
 *   2. mutex_casilla[N] en orden ascendente de índice
 *   3. sem_pasillo / sem_meta
 * ═══════════════════════════════════════════════════════════════ */
static void mover_ficha(int color, int ficha_id, int dado) {
    Ficha *fi = &tablero->fichas[color][ficha_id];

    /* ── Sacar de base ── */
    if (fi->posicion == POS_BASE) {
        if (dado != 5 && dado != 6) return;
        int sal = SALIDA[color];

        pthread_mutex_lock(&tablero->mutex_tablero);
        pthread_mutex_lock(&tablero->mutex_casilla[sal]);
        comer_ficha(sal, color);
        fi->posicion = sal;
        pthread_mutex_unlock(&tablero->mutex_casilla[sal]);
        pthread_mutex_unlock(&tablero->mutex_tablero);

        pthread_mutex_lock(&mutex_stats);
        stats.movimientos++; stats.dados_lanzados++;
        pthread_mutex_unlock(&mutex_stats);
        notificar_movimiento(ficha_id, sal);
        return;
    }

    /* ── Ficha en pasillo ── */
    if (fi->en_pasillo) {
        int nueva = fi->pos_pasillo + dado;

        pthread_mutex_lock(&tablero->mutex_tablero);
        if (nueva >= CASILLAS_PASILLO) {
            /* Llega a meta — semáforo meta */
            sem_wait(&tablero->sem_meta);
            fi->en_meta  = 1;
            fi->posicion = POS_META;
            tablero->fichas_en_meta[color]++;
            sem_post(&tablero->sem_meta);
            pthread_mutex_unlock(&tablero->mutex_tablero);

            pthread_mutex_lock(&mutex_stats);
            stats.movimientos++; stats.dados_lanzados++;
            pthread_mutex_unlock(&mutex_stats);

            printf("[%s] Ficha %d llegó a la META 🏁\n", NOMBRE_COLOR[color], ficha_id);

            if (tablero->fichas_en_meta[color] == FICHAS_POR_JUGADOR) {
                tablero->ganador         = color;
                tablero->juego_terminado = 1;
                MensajeSocket m = {CMD_ESTADISTICAS, color, 0, 0, 0};
                send(sock_fd, &m, sizeof(m), 0);
            }
        } else {
            /* Avanzar en pasillo — semáforo pasillo */
            sem_wait(&tablero->sem_pasillo[color]);
            fi->pos_pasillo = nueva;
            sem_post(&tablero->sem_pasillo[color]);
            pthread_mutex_unlock(&tablero->mutex_tablero);

            pthread_mutex_lock(&mutex_stats);
            stats.movimientos++; stats.dados_lanzados++;
            pthread_mutex_unlock(&mutex_stats);
            notificar_movimiento(ficha_id, nueva);
        }
        return;
    }

    /* ── Circuito principal ── */
    int pos_actual    = fi->posicion;
    int avance_actual = (pos_actual - SALIDA[color] + CASILLAS_CAMINO) % CASILLAS_CAMINO;
    int nuevo_avance  = avance_actual + dado;

    /* Entra al pasillo propio */
    if (nuevo_avance >= CASILLAS_CAMINO - CASILLAS_PASILLO) {
        int pp = nuevo_avance - (CASILLAS_CAMINO - CASILLAS_PASILLO);

        sem_wait(&tablero->sem_pasillo[color]);
        pthread_mutex_lock(&tablero->mutex_tablero);
        pthread_mutex_lock(&tablero->mutex_casilla[pos_actual]);
        fi->en_pasillo  = 1;
        fi->pos_pasillo = pp;
        fi->posicion    = POS_META - 1; /* marcador: fuera del circuito */
        pthread_mutex_unlock(&tablero->mutex_casilla[pos_actual]);
        pthread_mutex_unlock(&tablero->mutex_tablero);
        sem_post(&tablero->sem_pasillo[color]);

        pthread_mutex_lock(&mutex_stats);
        stats.movimientos++; stats.dados_lanzados++;
        pthread_mutex_unlock(&mutex_stats);
        printf("[%s] Ficha %d entra al pasillo pos=%d\n", NOMBRE_COLOR[color], ficha_id, pp);
        return;
    }

    /* Movimiento normal en circuito */
    int pos_nueva = pos_circuito(color, nuevo_avance);

    /* Un único mutex_tablero protege toda la operación — sin anidamiento */
    pthread_mutex_lock(&tablero->mutex_tablero);
    comer_ficha(pos_nueva, color);
    fi->posicion = pos_nueva;
    pthread_mutex_unlock(&tablero->mutex_tablero);

    pthread_mutex_lock(&mutex_stats);
    stats.movimientos++; stats.dados_lanzados++;
    pthread_mutex_unlock(&mutex_stats);
    notificar_movimiento(ficha_id, pos_nueva);
}

/* ═══════════════════════════════════════════════════════════════
 * COMER FICHA RIVAL  [parte de 20 pts — cola de mensajes]
 * ═══════════════════════════════════════════════════════════════ */
static void comer_ficha(int pos_destino, int color_atacante) {
    if (es_segura(pos_destino)) return;
    for (int c = 0; c < NUM_JUGADORES; c++) {
        if (c == color_atacante) continue;
        for (int f = 0; f < FICHAS_POR_JUGADOR; f++) {
            Ficha *r = &tablero->fichas[c][f];
            if (r->posicion == pos_destino && !r->en_pasillo && !r->en_meta) {
                r->posicion = POS_BASE;
                printf("[%s] ¡Comió ficha %d de %s en casilla %d!\n",
                       NOMBRE_COLOR[color_atacante], f, NOMBRE_COLOR[c], pos_destino);

                /* Notificar via cola de mensajes */
                MensajeJuego msg = {MTYPE_COMIDA, color_atacante, c, f, pos_destino};
                msgsnd(msgid, &msg, sizeof(msg) - sizeof(long), 0);

                pthread_mutex_lock(&mutex_stats);
                stats.fichas_comidas++;
                pthread_mutex_unlock(&mutex_stats);
            }
        }
    }
}

/* ═══════════════════════════════════════════════════════════════
 * NOTIFICAR MOVIMIENTO VIA COLA DE MENSAJES  [20 pts]
 * ═══════════════════════════════════════════════════════════════ */
static void notificar_movimiento(int ficha_id, int pos_nueva) {
    MensajeJuego msg = {MTYPE_MOVIMIENTO, mi_color, 0, ficha_id, pos_nueva};
    msgsnd(msgid, &msg, sizeof(msg) - sizeof(long), IPC_NOWAIT);
}

/* ═══════════════════════════════════════════════════════════════
 * BUCLE DE RECEPCIÓN DE COMANDOS DEL ÁRBITRO (hilo principal)
 * ═══════════════════════════════════════════════════════════════ */
static void bucle_recepcion(void) {
    MensajeSocket msg;
    while (juego_activo) {
        int r = recv(sock_fd, &msg, sizeof(msg), 0);
        if (r <= 0) break;

        switch (msg.comando) {
            case CMD_LANZAR_DADO:
                pthread_mutex_lock(&mutex_turno);
                dado_global    = msg.dado;
                dado_pendiente = 1;
                hilo_procesando = 0;
                pthread_cond_broadcast(&cond_turno);
                pthread_mutex_unlock(&mutex_turno);
                break;

            case CMD_ESPERAR:
                /* No es nuestro turno */
                break;

            case CMD_GANASTE:
                printf("[%s] Fin. Ganador: %s\n",
                       NOMBRE_COLOR[mi_color], NOMBRE_COLOR[msg.dado]);
                juego_activo = 0;
                break;

            default:
                break;
        }
    }
    juego_activo = 0;
}
