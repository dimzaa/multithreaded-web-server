#include <stdlib.h>
#include <string.h>
#include "log.h"
#include <pthread.h>
#include <unistd.h>   

int debug_sleep_time = 0;

struct Server_Log {
    char *buffer;
    int size;
    int capacity;
    pthread_mutex_t mutex;
    pthread_cond_t can_read;
    pthread_cond_t can_write;
    int readers;          
    int writer;            
    int waiting_writers;   
};


server_log create_log() {
    server_log log = malloc(sizeof(struct Server_Log));
    if (!log) return NULL;

    log->capacity = 1024;
    log->size = 0;
    log->buffer = malloc(log->capacity);

    pthread_mutex_init(&log->mutex, NULL);
    pthread_cond_init(&log->can_read, NULL);
    pthread_cond_init(&log->can_write, NULL);

    log->readers = 0;
    log->writer = 0;
    log->waiting_writers = 0;

    return log;
}

void destroy_log(server_log log) {
    if (!log) return;

    free(log->buffer);
    pthread_mutex_destroy(&log->mutex);
    pthread_cond_destroy(&log->can_read);
    pthread_cond_destroy(&log->can_write);
    free(log);
}

int get_log(server_log log, char** dst) {
    pthread_mutex_lock(&log->mutex);

    while (log->writer || log->waiting_writers > 0) {
        pthread_cond_wait(&log->can_read, &log->mutex);
    }
    log->readers++;

    pthread_mutex_unlock(&log->mutex);

    if (debug_sleep_time > 0) {
        sleep(debug_sleep_time);
    }

    *dst = malloc(log->size + 1);
    if (!*dst) {  
        pthread_mutex_lock(&log->mutex);
        log->readers--;
        if (log->readers == 0) pthread_cond_signal(&log->can_write);
        pthread_mutex_unlock(&log->mutex);
        return -1;
    }

    memcpy(*dst, log->buffer, log->size);
    (*dst)[log->size] = '\0';
    int len = log->size;

    /* ===== EXIT READER ===== */
    pthread_mutex_lock(&log->mutex);
    log->readers--;

    if (log->readers == 0) {
        pthread_cond_signal(&log->can_write);
    }

    pthread_mutex_unlock(&log->mutex);

    return len;
}


void add_to_log(server_log log, const char* data, int data_len)
{
    if (!log || !data || data_len <= 0) return;

    pthread_mutex_lock(&log->mutex);
    log->waiting_writers++;
    while (log->writer || log->readers > 0) {
        pthread_cond_wait(&log->can_write, &log->mutex);
    }
    log->waiting_writers--;
    log->writer = 1;

    pthread_mutex_unlock(&log->mutex);
    if (debug_sleep_time > 0) {
        sleep(debug_sleep_time);
    }
    if (log->size + data_len > log->capacity) {
        while (log->size + data_len > log->capacity) {
            log->capacity *= 2;
        }
        char *nb = realloc(log->buffer, log->capacity);
        if (!nb) {
            pthread_mutex_lock(&log->mutex);
            log->writer = 0;
            pthread_cond_signal(&log->can_write);
            pthread_mutex_unlock(&log->mutex);
            return;
        }
        log->buffer = nb;
    }

    memcpy(log->buffer + log->size, data, data_len);
    log->size += data_len;

    pthread_mutex_lock(&log->mutex);
    log->writer = 0;

    if (log->waiting_writers > 0) {
        pthread_cond_signal(&log->can_write);
    } else {
        pthread_cond_broadcast(&log->can_read);
    }

    pthread_mutex_unlock(&log->mutex);
}

