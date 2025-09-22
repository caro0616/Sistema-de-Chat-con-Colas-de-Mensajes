#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/types.h>
#include <sys/ipc.h>
#include <sys/msg.h>
#include <unistd.h>
#include <signal.h>
#include <time.h>
#include <errno.h>

#define MAX_SALAS 10
#define MAX_USUARIOS_POR_SALA 20
#define MAX_TEXTO 256
#define MAX_NOMBRE 50

// Tipos de mensaje (mtype en mensajes que llegan a la cola global)
#define T_JOIN 1      // cliente -> servidor: pide unirse a sala
#define T_JOIN_ACK 2  // servidor -> cliente (cola personal): confirmación
#define T_MSG 3       // cliente -> servidor: mensaje de chat
#define T_LEAVE 4     // cliente -> servidor: dejar sala
#define T_LIST 5      // cliente -> servidor: pedir lista de salas
#define T_LIST_R 6    // servidor -> cliente: respuesta / lista de salas
#define T_USERS 7     // cliente -> servidor: pedir lista de usuarios en sala
#define T_USERS_R 8   // servidor -> cliente: respuesta usuarios

typedef struct {
    long mtype;                // tipo de mensaje (para System V)
    pid_t pid;                 // PID del remitente (útil para identificar)
    int qid;                   // qid del remitente (cola personal)
    char remitente[MAX_NOMBRE];// nombre del usuario
    char sala[MAX_NOMBRE];     // sala objetivo
    char texto[MAX_TEXTO];     // texto o parámetros
} mensaje_t;

typedef struct {
    char nombre[MAX_NOMBRE];
    int cola_id; // id de la cola asociada a esta sala
    int num_usuarios;
    pid_t user_pids[MAX_USUARIOS_POR_SALA];
    int user_qids[MAX_USUARIOS_POR_SALA]; // qid personal (no la cola de la sala)
    char user_names[MAX_USUARIOS_POR_SALA][MAX_NOMBRE];
} sala_t;

sala_t salas[MAX_SALAS];
int num_salas = 0;

int cola_global = -1; // id de la cola global

// --- Helpers para manejo de salas ---
int buscar_sala(const char *nombre) {
    for (int i = 0; i < num_salas; ++i) {
        if (strcmp(salas[i].nombre, nombre) == 0) return i;
    }
    return -1;
}

int crear_sala(const char *nombre) {
    if (num_salas >= MAX_SALAS) return -1;
    // generar ftok con proyecto distinto por sala (1..)
    key_t key = ftok("/tmp", (char)(1 + num_salas));
    if (key == -1) {
        perror("ftok crear_sala");
        return -1;
    }
    int qid = msgget(key, IPC_CREAT | 0666);
    if (qid == -1) {
        perror("msgget crear_sala");
        return -1;
    }
    strncpy(salas[num_salas].nombre, nombre, MAX_NOMBRE);
    salas[num_salas].cola_id = qid;
    salas[num_salas].num_usuarios = 0;
    num_salas++;
    return num_salas - 1;
}

int agregar_usuario_a_sala(int idx, pid_t pid, int qid_personal, const char *nombre_usuario) {
    if (idx < 0 || idx >= num_salas) return -1;
    sala_t *s = &salas[idx];
    if (s->num_usuarios >= MAX_USUARIOS_POR_SALA) return -1;
    for (int i = 0; i < s->num_usuarios; ++i) {
        if (s->user_pids[i] == pid) return -1; // ya está
    }
    s->user_pids[s->num_usuarios] = pid;
    s->user_qids[s->num_usuarios] = qid_personal;
    strncpy(s->user_names[s->num_usuarios], nombre_usuario, MAX_NOMBRE);
    s->num_usuarios++;
    return 0;
}

int quitar_usuario_de_sala(int idx, pid_t pid) {
    if (idx < 0 || idx >= num_salas) return -1;
    sala_t *s = &salas[idx];
    int found = -1;
    for (int i = 0; i < s->num_usuarios; ++i) {
        if (s->user_pids[i] == pid) { found = i; break; }
    }
    if (found == -1) return -1;
    // desplazar
    for (int i = found; i < s->num_usuarios - 1; ++i) {
        s->user_pids[i] = s->user_pids[i+1];
        s->user_qids[i] = s->user_qids[i+1];
        strncpy(s->user_names[i], s->user_names[i+1], MAX_NOMBRE);
    }
    s->num_usuarios--;
    return 0;
}

// agrega línea al historial de la sala
void append_historial(const char *sala, const char *remitente, const char *texto) {
    char fname[128];
    snprintf(fname, sizeof(fname), "room_%s.log", sala);
    FILE *f = fopen(fname, "a");
    if (!f) return;
    time_t t = time(NULL);
    char buftime[64];
    strftime(buftime, sizeof(buftime), "%Y-%m-%d %H:%M:%S", localtime(&t));
    fprintf(f, "[%s] %s: %s\n", buftime, remitente, texto);
    fclose(f);
}

// Enviar mensaje a un usuario concreto en la cola de la sala usando mtype = pid_dest
void enviar_a_un_usuario_en_sala(int cola_sala_id, pid_t pid_dest, const char *remitente, const char *texto, const char *sala) {
    mensaje_t m;
    memset(&m, 0, sizeof(m));
    m.mtype = (long) pid_dest; // receptor leerá por su PID
    m.pid = 0;
    m.qid = 0;
    strncpy(m.remitente, remitente, MAX_NOMBRE);
    strncpy(m.sala, sala, MAX_NOMBRE);
    strncpy(m.texto, texto, MAX_TEXTO);
    if (msgsnd(cola_sala_id, &m, sizeof(m) - sizeof(long), 0) == -1) {
        // Si msgsnd falla, lo reportamos pero continuamos
        fprintf(stderr, "Warning: msgsnd a pid %d falló (cola %d): %s\n", (int)pid_dest, cola_sala_id, strerror(errno));
    }
}

// Reenviar mensaje a todos los usuarios de la sala (excepto opcionalmente al remitente)
void reenviar_a_sala(int idx_sala, const char *remitente, const char *texto, pid_t pid_remitente) {
    if (idx_sala < 0 || idx_sala >= num_salas) return;
    sala_t *s = &salas[idx_sala];
    int cola_sala = s->cola_id;
    for (int i = 0; i < s->num_usuarios; ++i) {
        pid_t pid_dest = s->user_pids[i];
        // opcional: enviar a todos incluyendo remitente; si quieres excluir:
        // if (pid_dest == pid_remitente) continue;
        enviar_a_un_usuario_en_sala(cola_sala, pid_dest, remitente, texto, s->nombre);
    }
    // Guardar en historial
    append_historial(s->nombre, remitente, texto);
}

void listar_salas_a_cliente(int qid_cliente) {
    mensaje_t resp;
    memset(&resp, 0, sizeof(resp));
    resp.mtype = T_LIST_R;
    resp.pid = 0;
    resp.qid = 0;
    char buf[MAX_TEXTO];
    buf[0] = '\0';
    for (int i = 0; i < num_salas; ++i) {
        strncat(buf, salas[i].nombre, sizeof(buf)-strlen(buf)-1);
        if (i+1 < num_salas) strncat(buf, ", ", sizeof(buf)-strlen(buf)-1);
    }
    if (num_salas == 0) strncpy(resp.texto, "No hay salas creadas.", MAX_TEXTO);
    else strncpy(resp.texto, buf, MAX_TEXTO);
    // enviamos a la cola personal del cliente
    if (msgsnd(qid_cliente, &resp, sizeof(resp) - sizeof(long), 0) == -1) {
        perror("msgsnd listar_salas_a_cliente");
    }
}

void listar_usuarios_a_cliente(int idx_sala, int qid_cliente) {
    mensaje_t resp;
    memset(&resp, 0, sizeof(resp));
    resp.mtype = T_USERS_R;
    if (idx_sala < 0 || idx_sala >= num_salas) {
        strncpy(resp.texto, "Sala no encontrada.", MAX_TEXTO);
    } else {
        sala_t *s = &salas[idx_sala];
        if (s->num_usuarios == 0) strncpy(resp.texto, "Sala vacía.", MAX_TEXTO);
        else {
            char buf[MAX_TEXTO];
            buf[0] = '\0';
            for (int i = 0; i < s->num_usuarios; ++i) {
                strncat(buf, s->user_names[i], sizeof(buf)-strlen(buf)-1);
                if (i+1 < s->num_usuarios) strncat(buf, ", ", sizeof(buf)-strlen(buf)-1);
            }
            strncpy(resp.texto, buf, MAX_TEXTO);
        }
    }
    if (msgsnd(qid_cliente, &resp, sizeof(resp) - sizeof(long), 0) == -1) {
        perror("msgsnd listar_usuarios_a_cliente");
    }
}

// --- limpieza al salir ---
void limpiar_y_salir(int signo) {
    printf("\nServidor: limpiando y saliendo...\n");
    if (cola_global != -1) {
        if (msgctl(cola_global, IPC_RMID, NULL) == -1) {
            perror("msgctl IPC_RMID global");
        } else {
            printf("Cola global eliminada.\n");
        }
    }
    // opcional: eliminar colas de salas
    for (int i = 0; i < num_salas; ++i) {
        if (salas[i].cola_id != -1) {
            if (msgctl(salas[i].cola_id, IPC_RMID, NULL) == -1) {
                perror("msgctl IPC_RMID sala");
            } else {
                printf("Cola sala '%s' eliminada.\n", salas[i].nombre);
            }
        }
    }
    exit(0);
}

int main() {
    // Crear cola global
    key_t key_global = ftok("/tmp", 'A');
    if (key_global == -1) {
        perror("ftok global");
        exit(1);
    }
    cola_global = msgget(key_global, IPC_CREAT | 0666);
    if (cola_global == -1) {
        perror("msgget global");
        exit(1);
    }

    // capturar Ctrl+C para limpiar
    signal(SIGINT, limpiar_y_salir);
    signal(SIGTERM, limpiar_y_salir);

    printf("Servidor de chat iniciado. Cola global id=%d. Esperando clientes...\n", cola_global);

    mensaje_t msg;
    while (1) {
        memset(&msg, 0, sizeof(msg));
        // Recibimos cualquier tipo (0) en la cola global
        if (msgrcv(cola_global, &msg, sizeof(msg) - sizeof(long), 0, 0) == -1) {
            if (errno == EINTR) continue;
            perror("msgrcv cola_global");
            continue;
        }

        if (msg.mtype == T_JOIN) {
            printf("JOIN: usuario='%s' pid=%d qid_personal=%d sala='%s'\n",
                   msg.remitente, (int)msg.pid, msg.qid, msg.sala);
            int idx = buscar_sala(msg.sala);
            if (idx == -1) {
                idx = crear_sala(msg.sala);
                if (idx == -1) {
                    fprintf(stderr, "Error: no se pudo crear sala %s\n", msg.sala);
                    // enviar respuesta de error al cliente (cola personal)
                    mensaje_t resp;
                    memset(&resp, 0, sizeof(resp));
                    resp.mtype = T_JOIN_ACK;
                    strncpy(resp.texto, "Error: no se pudo crear la sala (límite alcanzado).", MAX_TEXTO);
                    msgsnd(msg.qid, &resp, sizeof(resp) - sizeof(long), 0);
                    continue;
                }
                printf("Nueva sala creada: %s (cola=%d)\n", salas[idx].nombre, salas[idx].cola_id);
            }
            // agregar usuario
            if (agregar_usuario_a_sala(idx, msg.pid, msg.qid, msg.remitente) == 0) {
                // enviar confirmación a la cola personal del cliente:
                mensaje_t resp;
                memset(&resp, 0, sizeof(resp));
                resp.mtype = T_JOIN_ACK;
                resp.pid = 0;
                resp.qid = salas[idx].cola_id; // devolvemos la cola de la sala al cliente
                snprintf(resp.texto, MAX_TEXTO, "Te has unido a la sala: %s", salas[idx].nombre);
                if (msgsnd(msg.qid, &resp, sizeof(resp) - sizeof(long), 0) == -1) {
                    perror("msgsnd JOIN_ACK");
                } else {
                    printf("Usuario %s añadido a sala %s\n", msg.remitente, salas[idx].nombre);
                }
            } else {
                // error al agregar
                mensaje_t resp;
                memset(&resp, 0, sizeof(resp));
                resp.mtype = T_JOIN_ACK;
                strncpy(resp.texto, "No se pudo agregar a la sala (quizá ya estabas o sala llena).", MAX_TEXTO);
                msgsnd(msg.qid, &resp, sizeof(resp) - sizeof(long), 0);
            }
        }
        else if (msg.mtype == T_MSG) {
            // Mensaje de chat a reenviar
            printf("MSG: [%s] %s -> sala '%s'\n", msg.remitente, msg.texto, msg.sala);
            int idx = buscar_sala(msg.sala);
            if (idx == -1) {
                // responder al cliente que la sala no existe
                mensaje_t resp;
                memset(&resp, 0, sizeof(resp));
                resp.mtype = T_JOIN_ACK;
                strncpy(resp.texto, "Error: sala no existe.", MAX_TEXTO);
                msgsnd(msg.qid, &resp, sizeof(resp) - sizeof(long), 0);
                continue;
            }
            reenviar_a_sala(idx, msg.remitente, msg.texto, msg.pid);
        }
        else if (msg.mtype == T_LEAVE) {
            printf("LEAVE: usuario='%s' pid=%d sala='%s'\n", msg.remitente, (int)msg.pid, msg.sala);
            int idx = buscar_sala(msg.sala);
            if (idx != -1) {
                if (quitar_usuario_de_sala(idx, msg.pid) == 0) {
                    // enviar confirmación
                    mensaje_t resp;
                    memset(&resp, 0, sizeof(resp));
                    resp.mtype = T_JOIN_ACK;
                    strncpy(resp.texto, "Has salido de la sala.", MAX_TEXTO);
                    msgsnd(msg.qid, &resp, sizeof(resp) - sizeof(long), 0);
                }
                // si la sala quedó vacía, podemos eliminar su cola (opcional)
                if (salas[idx].num_usuarios == 0) {
                    int q = salas[idx].cola_id;
                    if (msgctl(q, IPC_RMID, NULL) == -1) {
                        perror("msgctl rm sala vacía");
                    } else {
                        printf("Sala '%s' eliminada (cola %d)\n", salas[idx].nombre, q);
                    }
                    // compactar salas array
                    for (int j = idx; j < num_salas - 1; ++j) salas[j] = salas[j+1];
                    num_salas--;
                }
            } else {
                mensaje_t resp;
                memset(&resp, 0, sizeof(resp));
                resp.mtype = T_JOIN_ACK;
                strncpy(resp.texto, "No estabas en esa sala.", MAX_TEXTO);
                msgsnd(msg.qid, &resp, sizeof(resp) - sizeof(long), 0);
            }
        }
        else if (msg.mtype == T_LIST) {
            printf("T_LIST pedido por pid=%d qid=%d\n", (int)msg.pid, msg.qid);
            listar_salas_a_cliente(msg.qid);
        }
        else if (msg.mtype == T_USERS) {
            printf("T_USERS pedido por pid=%d qid=%d sala=%s\n", (int)msg.pid, msg.qid, msg.sala);
            int idx = buscar_sala(msg.sala);
            listar_usuarios_a_cliente(idx, msg.qid);
        }
        else {
            printf("Mensaje desconocido tipo=%ld recibido\n", msg.mtype);
        }
    }

    return 0;
}