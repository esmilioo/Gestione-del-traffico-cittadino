#include <stdio.h>
#include <stdlib.h>
#include <pthread.h>
#include <semaphore.h>
#include <unistd.h>
#include <time.h>

#define NUM_AUTO    12          /* >= 10 thread auto */
#define DURATA_VERDE 3          /* secondi di verde per gruppo */
#define TEMPO_MIN    1
#define TEMPO_MAX    3

typedef enum { NORD = 0, SUD, EST, OVEST } Direzione;
typedef enum { NORMALE = 0, EMERGENZA }    Tipo;

const char* nome_dir[] = { "NORD", "SUD", "EST", "OVEST" };

/* --- Stato condiviso --- */
sem_t           sem_incrocio;      /* 1 auto per volta in incrocio */
pthread_mutex_t mutex_stato;       /* protegge tutto lo stato sotto    */
pthread_cond_t  cond_semaforo;     /* risveglia auto in attesa         */

Direzione semaforo_verde   = NORD;
int       auto_in_incrocio = 0;
int       emergenza_attiva = 0;
Direzione direzione_emergenza = NORD;
volatile int ferma_semaforo = 0;

typedef struct {
    int       id;
    Direzione dir;
    Tipo      tipo;
} Auto;

/* NORD/SUD compatibili tra loro; EST/OVEST compatibili tra loro */
int compatibile(Direzione a, Direzione b) {
    int ga = (a == NORD || a == SUD) ? 0 : 1;
    int gb = (b == NORD || b == SUD) ? 0 : 1;
    return ga == gb;
}

/* --- Thread del semaforo: alterna i due gruppi --- */
void* thread_semaforo(void* arg) {
    (void)arg;
    int fase = 0;
    while (!ferma_semaforo) {
        sleep(DURATA_VERDE);
        pthread_mutex_lock(&mutex_stato);
        if (!ferma_semaforo && !emergenza_attiva) {
            fase = (fase + 1) % 2;
            semaforo_verde = (fase == 0) ? NORD : EST;
            printf("\n[SEMAFORO] Verde per %s - %s\n\n",
                   nome_dir[semaforo_verde],
                   nome_dir[semaforo_verde == NORD ? SUD : OVEST]);
            pthread_cond_broadcast(&cond_semaforo);
        }
        pthread_mutex_unlock(&mutex_stato);
    }
    return NULL;
}

/* --- Thread automobile --- */
void* gestione_auto(void* arg) {
    Auto* a = (Auto*)arg;

    printf("Auto %d arriva da %s%s\n", a->id, nome_dir[a->dir],
           a->tipo == EMERGENZA ? " [EMERGENZA]" : "");

    /* Priorità per mezzi di emergenza */
    pthread_mutex_lock(&mutex_stato);
    if (a->tipo == EMERGENZA) {
        emergenza_attiva     = 1;
        direzione_emergenza  = a->dir;
        printf("Auto %d [EMERGENZA] richiede priorità!\n", a->id);
        if (!compatibile(semaforo_verde, a->dir)) {
            semaforo_verde = a->dir;
            printf("[SEMAFORO] *** Forzo VERDE %s per emergenza ***\n",
                   nome_dir[a->dir]);
        }
        pthread_cond_broadcast(&cond_semaforo);
    }
    printf("Auto %d attende il verde (verde attuale: %s)\n",
           a->id, nome_dir[semaforo_verde]);
    while (!compatibile(a->dir, semaforo_verde)) {
        pthread_cond_wait(&cond_semaforo, &mutex_stato);
    }
    pthread_mutex_unlock(&mutex_stato);

    /* Attraversamento protetto dal semaforo POSIX */
    sem_wait(&sem_incrocio);

    pthread_mutex_lock(&mutex_stato);
    auto_in_incrocio++;
    printf("Auto %d ATTRAVERSA da %s (in incrocio: %d)\n",
           a->id, nome_dir[a->dir], auto_in_incrocio);
    pthread_mutex_unlock(&mutex_stato);

    sleep(TEMPO_MIN + rand() % (TEMPO_MAX - TEMPO_MIN + 1));

    pthread_mutex_lock(&mutex_stato);
    auto_in_incrocio--;
    printf("Auto %d ha attraversato (in incrocio: %d)\n",
           a->id, auto_in_incrocio);
    if (a->tipo == EMERGENZA && auto_in_incrocio == 0) {
        emergenza_attiva = 0;
        printf("[SEMAFORO] Emergenza terminata\n");
        pthread_cond_broadcast(&cond_semaforo);
    }
    pthread_mutex_unlock(&mutex_stato);

    sem_post(&sem_incrocio);
    return NULL;
}

int main() {
    pthread_t thread_auto[NUM_AUTO];
    pthread_t thread_sem;
    Auto      auto_arr[NUM_AUTO];
    int i;

    srand(time(NULL));

    if (sem_init(&sem_incrocio, 0, 1) != 0) {
        perror("Errore nell'avvio del semaforo");
        return EXIT_FAILURE;
    }
    if (pthread_mutex_init(&mutex_stato, NULL) != 0) {
        perror("Errore nell'avvio del mutex");
        return EXIT_FAILURE;
    }
    if (pthread_cond_init(&cond_semaforo, NULL) != 0) {
        perror("Errore nell'avvio della condition variable");
        return EXIT_FAILURE;
    }

    printf("[SEMAFORO] Verde iniziale per NORD - SUD\n\n");
    pthread_create(&thread_sem, NULL, thread_semaforo, NULL);

    for (i = 0; i < NUM_AUTO; i++) {
        auto_arr[i].id   = i + 1;
        auto_arr[i].dir  = (Direzione)(rand() % 4);
        auto_arr[i].tipo = (i == 3 || i == 8) ? EMERGENZA : NORMALE;
        if (pthread_create(&thread_auto[i], NULL, gestione_auto,
                           &auto_arr[i]) != 0) {
            perror("Errore nella creazione del thread");
            return EXIT_FAILURE;
        }
        usleep((200 + rand() % 800) * 1000);   /* arrivi scaglionati */
    }

    for (i = 0; i < NUM_AUTO; i++) {
        pthread_join(thread_auto[i], NULL);
    }

    ferma_semaforo = 1;
    pthread_join(thread_sem, NULL);

    sem_destroy(&sem_incrocio);
    pthread_mutex_destroy(&mutex_stato);
    pthread_cond_destroy(&cond_semaforo);

    printf("\nSimulazione terminata.\n");
    return EXIT_SUCCESS;
}