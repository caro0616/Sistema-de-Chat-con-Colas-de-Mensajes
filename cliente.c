#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/types.h>
#include <sys/ipc.h>
#include <sys/msg.h>
#include <unistd.h>
#include <pthread.h>
#include <signal.h>
#include <errno.h>

#define MAX_TEXTO 256
#define MAX_NOMBRE 50

// mismos tipos que en servidor
#define T_JOIN 1
#define T_JOIN_ACK 2
#define T_MSG 3
#define T_LEAVE 4
#define T_LIST 5
#define T_LIST_R 6
#define T_USERS 7
#define T_USERS_R 8

typedef struct {
    long mtype;
    pid_t pid;
    int qid;
    char remitente[MAX_NOMBRE];
    char sala[MAX_NOMBRE];
    char texto[MAX_TEXTO];
} mensaje_t;

int cola_global = -1;
int cola_personal = -1;
int cola_sala_actual = -1;
char sala_actual[MAX_NOMBRE] = "";
char nombre_usuario[MAX_NOMBRE];
pid_t mi_pid;

int sala_receiver_running = 0;
pthread_t sala_thread;
pthread_mutex_t sala_mutex = PTHREAD_MUTEX_INITIALIZER;

void limpiar_y_salir(int signo) {
    // avisar al servidor que nos vamos (si estamos en sala)
    if (cola_global != -1) {
        mensaje_t m;
        memset(&m, 0, sizeof(m));
        m.mtype = T_LEAVE;
        m.pid = mi_pid;
        m.qid = cola_personal;
        strncpy(m.remitente, nombre_usuario, MAX_NOMBRE);
        snprintf(m.sala, MAX_NOMBRE, "%s", sala_actual);
        msgsnd(cola_global, &m, sizeof(m) - sizeof(long), 0);
    }
    // eliminar cola personal
    if (cola_personal != -1) {
        msgctl(cola_personal, IPC_RMID, NULL);
    }
    printf("\nCliente terminado.\n");
    exit(0);
}

// hilo que escucha la cola de la sala en la que estoy (usa msgrcv con tipo = mi_pid)
void *sala_receiver(void *arg) {
    int cola = *(int*)arg;
    mensaje_t m;
    while (1) {
        // bloqueante por ahora: esperar mensajes destinados a mi PID
        if (msgrcv(cola, &m, sizeof(m) - sizeof(long), (long)mi_pid, 0) == -1) {
            if (errno == EINTR) continue;
            perror("msgrcv sala_receiver");
            break;
        }
        // mostrar mensaje de chat
        printf("\n%s: %s\n> ", m.remitente, m.texto);
        fflush(stdout);
    }
    return NULL;
}

// hilo que escucha mi cola personal (para JOIN_ACK, LIST_R, USERS_R)
void *personal_receiver(void *arg) {
    mensaje_t m;
    while (1) {
        if (msgrcv(cola_personal, &m, sizeof(m) - sizeof(long), 0, 0) == -1) {
            if (errno == EINTR) continue;
            perror("msgrcv personal");
            break;
        }
        if (m.mtype == T_JOIN_ACK) {
            printf("\n[server] %s\n> ", m.texto);
            fflush(stdout);
            // si m.qid contiene la cola de la sala, unirse a ella (iniciar receptor de sala)
            if (m.qid > 0) {
                pthread_mutex_lock(&sala_mutex);
                if (sala_receiver_running) {
                    // si ya había un hilo receptor, debería cerrarse; para simplicidad, no manejamos múltiples salas simultáneas
                    // (podríamos enviar señal al thread o usar variable de control).
                }
                cola_sala_actual = m.qid;
                // lanzar thread receptor de la sala
                sala_receiver_running = 1;
                pthread_create(&sala_thread, NULL, sala_receiver, &cola_sala_actual);
                pthread_detach(sala_thread);
                pthread_mutex_unlock(&sala_mutex);
            }
        } else if (m.mtype == T_LIST_R) {
            printf("\n[Salas disponibles] %s\n> ", m.texto);
            fflush(stdout);
        } else if (m.mtype == T_USERS_R) {
            printf("\n[Usuarios] %s\n> ", m.texto);
            fflush(stdout);
        } else {
            // otros tipos
            printf("\n[server] %s\n> ", m.texto);
            fflush(stdout);
        }
    }
    return NULL;
}

int main(int argc, char *argv[]) {
    if (argc != 2) {
        printf("Uso: %s <nombre_usuario>\n", argv[0]);
        exit(1);
    }
    strncpy(nombre_usuario, argv[1], MAX_NOMBRE);
    mi_pid = getpid();

    // crear cola personal (IPC_PRIVATE -> me devuelve qid)
    cola_personal = msgget(IPC_PRIVATE, IPC_CREAT | 0666);
    if (cola_personal == -1) {
        perror("msgget cola_personal");
        exit(1);
    }

    // conectar a la cola global del servidor (debe existir)
    key_t key_global = ftok("/tmp", 'A');
    if (key_global == -1) { perror("ftok cliente"); exit(1); }
    cola_global = msgget(key_global, 0666);
    if (cola_global == -1) {
        perror("No se pudo conectar a la cola global (¿iniciaste el servidor?)");
        // limpiar cola personal antes de salir
        msgctl(cola_personal, IPC_RMID, NULL);
        exit(1);
    }

    // instalar handler para Ctrl+C
    signal(SIGINT, limpiar_y_salir);
    signal(SIGTERM, limpiar_y_salir);

    // iniciar hilo que escucha cola personal
    pthread_t personal_thread;
    pthread_create(&personal_thread, NULL, personal_receiver, NULL);
    pthread_detach(personal_thread);

    printf("Bienvenido, %s. Escribe 'join <sala>' para unirte o '/list' para listar salas.\n", nombre_usuario);

    char linea[512];
    while (1) {
        printf("> ");
        if (!fgets(linea, sizeof(linea), stdin)) {
            // EOF
            limpiar_y_salir(0);
        }
        // quitar newline
        linea[strcspn(linea, "\n")] = '\0';
        if (strncmp(linea, "join ", 5) == 0) {
            char sala[128];
            sscanf(linea + 5, "%127s", sala);
            // enviar JOIN al servidor
            mensaje_t m;
            memset(&m, 0, sizeof(m));
            m.mtype = T_JOIN;
            m.pid = mi_pid;
            m.qid = cola_personal; // enviamos la cola personal para recibir ACK/respuestas
            strncpy(m.remitente, nombre_usuario, MAX_NOMBRE);
            strncpy(m.sala, sala, MAX_NOMBRE);
            if (msgsnd(cola_global, &m, sizeof(m) - sizeof(long), 0) == -1) {
                perror("msgsnd JOIN");
            } else {
                // guardamos la sala objetivo localmente (será confirmada por el servidor)
                strncpy(sala_actual, sala, MAX_NOMBRE);
            }
        }
        else if (strcmp(linea, "/list") == 0) {
            mensaje_t m;
            memset(&m, 0, sizeof(m));
            m.mtype = T_LIST;
            m.pid = mi_pid;
            m.qid = cola_personal;
            if (msgsnd(cola_global, &m, sizeof(m) - sizeof(long), 0) == -1) {
                perror("msgsnd LIST");
            }
        }
        else if (strncmp(linea, "/users ", 7) == 0) {
            char sala[128];
            sscanf(linea + 7, "%127s", sala);
            mensaje_t m;
            memset(&m, 0, sizeof(m));
            m.mtype = T_USERS;
            m.pid = mi_pid;
            m.qid = cola_personal;
            strncpy(m.sala, sala, MAX_NOMBRE);
            if (msgsnd(cola_global, &m, sizeof(m) - sizeof(long), 0) == -1) {
                perror("msgsnd USERS");
            }
        }
        else if (strcmp(linea, "/leave") == 0) {
            if (strlen(sala_actual) == 0) {
                printf("No estás en ninguna sala.\n");
                continue;
            }
            mensaje_t m;
            memset(&m, 0, sizeof(m));
            m.mtype = T_LEAVE;
            m.pid = mi_pid;
            m.qid = cola_personal;
            strncpy(m.remitente, nombre_usuario, MAX_NOMBRE);
            strncpy(m.sala, sala_actual, MAX_NOMBRE);
            if (msgsnd(cola_global, &m, sizeof(m) - sizeof(long), 0) == -1) {
                perror("msgsnd LEAVE");
            } else {
                // limpiar estado local
                sala_actual[0] = '\0';
                // Nota: el thread receptor de la sala seguirá bloqueado hasta que se reciba un mensaje o la cola sea eliminada.
                // Para simplificar, no forzamos su terminación aquí.
            }
        }
        else if (strlen(linea) == 0) {
            continue;
        }
        else {
            // es un mensaje para la sala actual
            if (strlen(sala_actual) == 0) {
                printf("No estás en ninguna sala. Usa 'join <sala>' primero.\n");
                continue;
            }
            mensaje_t m;
            memset(&m, 0, sizeof(m));
            m.mtype = T_MSG;
            m.pid = mi_pid;
            m.qid = cola_personal;
            strncpy(m.remitente, nombre_usuario, MAX_NOMBRE);
            strncpy(m.sala, sala_actual, MAX_NOMBRE);
            strncpy(m.texto, linea, MAX_TEXTO);
            if (msgsnd(cola_global, &m, sizeof(m) - sizeof(long), 0) == -1) {
                perror("msgsnd MSG");
            } else {
                // echo local (opcional)
                // printf("Tú: %s\n", linea);
            }
        }
    }

    return 0;
}