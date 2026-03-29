#include "segel.h"
#include "request.h"
#include "log.h"
#include <pthread.h>
#include <sys/time.h>
#include <stdlib.h>
#include <stdio.h>
#include <unistd.h>


typedef struct {
    int connfd;
    struct timeval arrival_time;
} request_t;

static request_t *queue = NULL;
static int queue_size = 0;
static int queue_head = 0;
static int queue_tail = 0;
static int queue_count = 0;

static int in_system = 0;

static pthread_mutex_t queue_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t queue_not_empty = PTHREAD_COND_INITIALIZER;
static pthread_cond_t queue_not_full  = PTHREAD_COND_INITIALIZER;

static server_log global_log = NULL;

static void *worker_thread(void *arg)
{
    threads_stats t_stats = (threads_stats)arg;

    while (1) {

        pthread_mutex_lock(&queue_mutex);

        while (queue_count == 0) {
            pthread_cond_wait(&queue_not_empty, &queue_mutex);
        }

        request_t req = queue[queue_head];
        queue_head = (queue_head + 1) % queue_size;
        queue_count--;

        pthread_mutex_unlock(&queue_mutex);
        time_stats tm_stats;
        tm_stats.task_arrival = req.arrival_time;
        gettimeofday(&tm_stats.task_dispatch, NULL);

        requestHandle(req.connfd, tm_stats, t_stats, global_log);
        Close(req.connfd);
        pthread_mutex_lock(&queue_mutex);

        in_system--;
        pthread_cond_signal(&queue_not_full);

        pthread_mutex_unlock(&queue_mutex);
    }

    return NULL;
}
int main(int argc, char *argv[])
{
    if (argc != 5) {
        fprintf(stderr,
            "Usage: %s <port> <threads> <queue_size> <sleep>\n",
            argv[0]);
        exit(1);
    }

    int port        = atoi(argv[1]);
    int threads_num = atoi(argv[2]);
    queue_size      = atoi(argv[3]);
    int sleep_time  = atoi(argv[4]);

    if (port < 1024 || port > 65535 ||
        threads_num <= 0 ||
        queue_size <= 0) {
        fprintf(stderr, "Invalid arguments\n");
        exit(1);
    }

    debug_sleep_time = sleep_time;

    global_log = create_log();
    if (!global_log) {
        fprintf(stderr, "Failed to create server log\n");
        exit(1);
    }

    queue = malloc(sizeof(request_t) * queue_size);
    if (!queue) {
        perror("malloc queue");
        exit(1);
    }
    pthread_t *workers = malloc(sizeof(pthread_t) * threads_num);
    threads_stats *stats_arr = malloc(sizeof(threads_stats) * threads_num);

    for (int i = 0; i < threads_num; i++) {
        stats_arr[i] = malloc(sizeof(struct Threads_stats));
        stats_arr[i]->id = i + 1;
        stats_arr[i]->stat_req = 0;
        stats_arr[i]->dynm_req = 0;
        stats_arr[i]->post_req = 0;
        stats_arr[i]->total_req = 0;

        pthread_create(&workers[i], NULL, worker_thread, stats_arr[i]);
    }

    int listenfd = Open_listenfd(port);
    while (1) {

        struct sockaddr_in clientaddr;
        socklen_t clientlen = sizeof(clientaddr);
        pthread_mutex_lock(&queue_mutex);

        while (in_system == queue_size) {
            pthread_cond_wait(&queue_not_full, &queue_mutex);
        }

        pthread_mutex_unlock(&queue_mutex);
        int connfd = Accept(listenfd, (SA *)&clientaddr, &clientlen);

        struct timeval now;
        gettimeofday(&now, NULL);

        pthread_mutex_lock(&queue_mutex);

        queue[queue_tail].connfd = connfd;
        queue[queue_tail].arrival_time = now;

        queue_tail = (queue_tail + 1) % queue_size;
        queue_count++;
        in_system++;

        pthread_cond_signal(&queue_not_empty);
        pthread_mutex_unlock(&queue_mutex);
    }

    destroy_log(global_log);
    Close(listenfd);
    return 0;
}
