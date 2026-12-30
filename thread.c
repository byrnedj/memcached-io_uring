/* -*- Mode: C; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 * Thread management for memcached.
 */
#include "memcached.h"
#include "hugepage.h"
#ifdef EXTSTORE
#include "storage.h"
#endif
#ifdef HAVE_EVENTFD
#include <sys/eventfd.h>
#endif
#ifdef PROXY
#include "proto_proxy.h"
#endif
#include <assert.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <pthread.h>
#include <poll.h>
#include <net/if.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <linux/netlink.h>
#include <linux/genetlink.h>
#include <liburing.h>
#include "queue.h"
#include "tls.h"

#ifdef __sun
#include <atomic.h>
#endif

#define ITEMS_PER_ALLOC 64

/* An item in the connection queue. */
enum conn_queue_item_modes {
    queue_new_conn,   /* brand new connection. */
    queue_pause,      /* pause thread */
    queue_timeout,    /* socket sfd timed out */
    queue_redispatch, /* return conn from side thread */
    queue_stop,       /* exit thread */
#ifdef PROXY
    queue_proxy_reload, /* signal proxy to reload worker VM */
#endif
};
typedef struct conn_queue_item CQ_ITEM;
struct conn_queue_item {
    int               sfd;
    enum conn_states  init_state;
    int               event_flags;
    int               read_buffer_size;
    enum network_transport     transport;
    enum conn_queue_item_modes mode;
    conn *c;
    void    *ssl;
    uint64_t conntag;
    enum protocol bproto;
    io_pending_t *io; // IO when used for deferred IO handling.
    STAILQ_ENTRY(conn_queue_item) i_next;
};

/* A connection queue. */
typedef struct conn_queue CQ;
struct conn_queue {
    STAILQ_HEAD(conn_ev_head, conn_queue_item) head;
    pthread_mutex_t lock;
    cache_t *cache; /* freelisted objects */
};

/* Locks for cache LRU operations */
pthread_mutex_t lru_locks[POWER_LARGEST];

/* Connection lock around accepting new connections */
pthread_mutex_t conn_lock = PTHREAD_MUTEX_INITIALIZER;

#if !defined(HAVE_GCC_ATOMICS) && !defined(__sun)
pthread_mutex_t atomics_mutex = PTHREAD_MUTEX_INITIALIZER;
#endif

/* Lock for global stats */
static pthread_mutex_t stats_lock = PTHREAD_MUTEX_INITIALIZER;

/* Lock to cause worker threads to hang up after being woken */
static pthread_mutex_t worker_hang_lock;

static pthread_mutex_t *item_locks;
/* size of the item lock hash table */
static uint32_t item_lock_count;
static unsigned int item_lock_hashpower;
#define hashsize(n) ((unsigned long int)1<<(n))
#define hashmask(n) (hashsize(n)-1)

/*
 * Each libevent instance has a wakeup pipe, which other threads
 * can use to signal that they've put a new connection on its queue.
 */
static LIBEVENT_THREAD *threads;

/*
 * Number of worker threads that have finished setting themselves up.
 */
static int init_count = 0;
static pthread_mutex_t init_lock;
static pthread_cond_t init_cond;

static void notify_worker(LIBEVENT_THREAD *t, CQ_ITEM *item);
static void notify_worker_fd(LIBEVENT_THREAD *t, int sfd, enum conn_queue_item_modes mode);
static CQ_ITEM *cqi_new(CQ *cq);
static void cq_push(CQ *cq, CQ_ITEM *item);

static void memcached_thread_io_uring_init(LIBEVENT_THREAD *me);
void memcached_thread_io_uring_cleanup(LIBEVENT_THREAD *me);
static void worker_io_uring_loop(LIBEVENT_THREAD *me);
static void thread_zcrx_rearm_event(LIBEVENT_THREAD *me);
#define ZCRX_EVENT_ALLOC_FAIL_V75 0     /* zero-copy receive: the card found no free buffer in the area */

static void thread_libevent_process(evutil_socket_t fd, short which, void *arg);
static void thread_libevent_ionotify(evutil_socket_t fd, short which, void *arg);

/* item_lock() must be held for an item before any modifications to either its
 * associated hash bucket, or the structure itself.
 * LRU modifications must hold the item lock, and the LRU lock.
 * LRU's accessing items must item_trylock() before modifying an item.
 * Items accessible from an LRU must not be freed or modified
 * without first locking and removing from the LRU.
 */

void item_lock(uint32_t hv) {
    mutex_lock(&item_locks[hv & hashmask(item_lock_hashpower)]);
}

void *item_trylock(uint32_t hv) {
    pthread_mutex_t *lock = &item_locks[hv & hashmask(item_lock_hashpower)];
    if (pthread_mutex_trylock(lock) == 0) {
        return lock;
    }
    return NULL;
}

void item_trylock_unlock(void *lock) {
    mutex_unlock((pthread_mutex_t *) lock);
}

void item_unlock(uint32_t hv) {
    mutex_unlock(&item_locks[hv & hashmask(item_lock_hashpower)]);
}

static void wait_for_thread_registration(int nthreads) {
    while (init_count < nthreads) {
        pthread_cond_wait(&init_cond, &init_lock);
    }
}

static void register_thread_initialized(void) {
    pthread_mutex_lock(&init_lock);
    init_count++;
    pthread_cond_signal(&init_cond);
    pthread_mutex_unlock(&init_lock);
    /* Force worker threads to pile up if someone wants us to */
    pthread_mutex_lock(&worker_hang_lock);
    pthread_mutex_unlock(&worker_hang_lock);
}

/* Must not be called with any deeper locks held */
void pause_threads(enum pause_thread_types type) {
    int i;
    bool pause_workers = false;

    switch (type) {
        case PAUSE_ALL_THREADS:
            slab_maintenance_pause(settings.slab_rebal);
            lru_maintainer_pause();
            lru_crawler_pause();
#ifdef EXTSTORE
            storage_compact_pause();
            storage_write_pause();
#endif
        case PAUSE_WORKER_THREADS:
            pause_workers = true;
            pthread_mutex_lock(&worker_hang_lock);
            break;
        case RESUME_ALL_THREADS:
            slab_maintenance_resume(settings.slab_rebal);
            lru_maintainer_resume();
            lru_crawler_resume();
#ifdef EXTSTORE
            storage_compact_resume();
            storage_write_resume();
#endif
        case RESUME_WORKER_THREADS:
            pthread_mutex_unlock(&worker_hang_lock);
            break;
        default:
            fprintf(stderr, "Unknown lock type: %d\n", type);
            assert(1 == 0);
            break;
    }

    /* Only send a message if we have one. */
    if (!pause_workers) {
        return;
    }

    pthread_mutex_lock(&init_lock);
    init_count = 0;
    for (i = 0; i < settings.num_threads; i++) {
        notify_worker_fd(&threads[i], 0, queue_pause);
    }
    wait_for_thread_registration(settings.num_threads);
    pthread_mutex_unlock(&init_lock);
}

// MUST not be called with any deeper locks held
// MUST be called only by parent thread
// Note: listener thread is the "main" event base, which has exited its
// loop in order to call this function.
void stop_threads(void) {
    int i;

    // assoc can call pause_threads(), so we have to stop it first.
    stop_assoc_maintenance_thread();
    if (settings.verbose > 0)
        fprintf(stderr, "stopped assoc\n");

    if (settings.verbose > 0)
        fprintf(stderr, "asking workers to stop\n");

    pthread_mutex_lock(&worker_hang_lock);
    pthread_mutex_lock(&init_lock);
    init_count = 0;
    for (i = 0; i < settings.num_threads; i++) {
        notify_worker_fd(&threads[i], 0, queue_stop);
    }
    wait_for_thread_registration(settings.num_threads);
    pthread_mutex_unlock(&init_lock);

    // All of the workers are hung but haven't done cleanup yet.

    if (settings.verbose > 0)
        fprintf(stderr, "asking background threads to stop\n");

    // stop each side thread.
    // TODO: Verify these all work if the threads are already stopped
    stop_item_crawler_thread(CRAWLER_WAIT);
    if (settings.verbose > 0)
        fprintf(stderr, "stopped lru crawler\n");
    if (settings.lru_maintainer_thread) {
        stop_lru_maintainer_thread();
        if (settings.verbose > 0)
            fprintf(stderr, "stopped maintainer\n");
    }
    if (settings.slab_reassign) {
        stop_slab_maintenance_thread(settings.slab_rebal);
        if (settings.verbose > 0)
            fprintf(stderr, "stopped slab mover\n");
    }
    logger_stop();
    if (settings.verbose > 0)
        fprintf(stderr, "stopped logger thread\n");
    stop_conn_timeout_thread();
    if (settings.verbose > 0)
        fprintf(stderr, "stopped idle timeout thread\n");

    // Close all connections then let the workers finally exit.
    if (settings.verbose > 0)
        fprintf(stderr, "closing connections\n");
    conn_close_all();
    pthread_mutex_unlock(&worker_hang_lock);
    if (settings.verbose > 0)
        fprintf(stderr, "reaping worker threads\n");
    for (i = 0; i < settings.num_threads; i++) {
        pthread_join(threads[i].thread_id, NULL);
    }

    // Clean up io_uring resources for each thread
    if (settings.use_io_uring) {
        for (i = 0; i < settings.num_threads; i++) {
            memcached_thread_io_uring_cleanup(&threads[i]);
        }
    }

    if (settings.verbose > 0)
        fprintf(stderr, "all background threads stopped\n");

    // At this point, every background thread must be stopped.
}

/*
 * Initializes a connection queue.
 */
static void cq_init(CQ *cq) {
    pthread_mutex_init(&cq->lock, NULL);
    STAILQ_INIT(&cq->head);
    cq->cache = cache_create("cq", sizeof(CQ_ITEM), sizeof(char *));
    if (cq->cache == NULL) {
        fprintf(stderr, "Failed to create connection queue cache\n");
        exit(EXIT_FAILURE);
    }
}

/*
 * Looks for an item on a connection queue, but doesn't block if there isn't
 * one.
 * Returns the item, or NULL if no item is available
 */
static CQ_ITEM *cq_pop(CQ *cq) {
    CQ_ITEM *item;

    pthread_mutex_lock(&cq->lock);
    item = STAILQ_FIRST(&cq->head);
    if (item != NULL) {
        STAILQ_REMOVE_HEAD(&cq->head, i_next);
    }
    pthread_mutex_unlock(&cq->lock);

    return item;
}

/*
 * Adds an item to a connection queue.
 */
static void cq_push(CQ *cq, CQ_ITEM *item) {
    pthread_mutex_lock(&cq->lock);
    STAILQ_INSERT_TAIL(&cq->head, item, i_next);
    pthread_mutex_unlock(&cq->lock);
}

/*
 * Returns a fresh connection queue item.
 */
static CQ_ITEM *cqi_new(CQ *cq) {
    CQ_ITEM *item = cache_alloc(cq->cache);
    if (item == NULL) {
        STATS_LOCK();
        stats.malloc_fails++;
        STATS_UNLOCK();
    }
    return item;
}

/*
 * Frees a connection queue item (adds it to the freelist.)
 */
static void cqi_free(CQ *cq, CQ_ITEM *item) {
    cache_free(cq->cache, item);
}

// TODO: Skip notify if queue wasn't empty?
// - Requires cq_push() returning a "was empty" flag
// - Requires event handling loop to pop the entire queue and work from that
// instead of the ev_count work there now.
// In testing this does result in a large performance uptick, but unclear how
// much that will transfer from a synthetic benchmark.
static void notify_worker(LIBEVENT_THREAD *t, CQ_ITEM *item) {
    cq_push(t->ev_queue, item);
#ifdef HAVE_EVENTFD
    uint64_t u = 1;
    if (write(t->n.notify_event_fd, &u, sizeof(uint64_t)) != sizeof(uint64_t)) {
        perror("failed writing to worker eventfd");
        /* TODO: This is a fatal problem. Can it ever happen temporarily? */
    }
#else
    char buf[1] = "c";
    if (write(t->n.notify_send_fd, buf, 1) != 1) {
        perror("Failed writing to notify pipe");
        /* TODO: This is a fatal problem. Can it ever happen temporarily? */
    }
#endif
}

// NOTE: An external func that takes a conn *c might be cleaner overall.
static void notify_worker_fd(LIBEVENT_THREAD *t, int sfd, enum conn_queue_item_modes mode) {
    CQ_ITEM *item;
    while ( (item = cqi_new(t->ev_queue)) == NULL ) {
        // NOTE: most callers of this function cannot fail, but mallocs in
        // theory can fail. Small mallocs essentially never do without also
        // killing the process. Syscalls can also fail but the original code
        // never handled this either.
        // As a compromise, I'm leaving this note and this loop: This alloc
        // cannot fail, but pre-allocating the data is too much code in an
        // area I want to keep more lean. If this CQ business becomes a more
        // generic queue I'll reconsider.
    }

    item->mode = mode;
    item->sfd = sfd;
    notify_worker(t, item);
}

/*
 * Creates a worker thread.
 */
static void create_worker(void *(*func)(void *), void *arg) {
    pthread_attr_t  attr;
    int             ret;

    pthread_attr_init(&attr);

    if ((ret = pthread_create(&((LIBEVENT_THREAD*)arg)->thread_id, &attr, func, arg)) != 0) {
        fprintf(stderr, "Can't create thread: %s\n",
                strerror(ret));
        exit(1);
    }

    thread_setname(((LIBEVENT_THREAD*)arg)->thread_id, "mc-worker");
}

/*
 * Sets whether or not we accept new connections.
 */
void accept_new_conns(const bool do_accept) {
    pthread_mutex_lock(&conn_lock);
    do_accept_new_conns(do_accept);
    pthread_mutex_unlock(&conn_lock);
}
/****************************** LIBEVENT THREADS *****************************/

static void setup_thread_notify(LIBEVENT_THREAD *me, struct thread_notify *tn,
        void(*cb)(int, short, void *)) {
#ifdef HAVE_EVENTFD
    event_set(&tn->notify_event, tn->notify_event_fd,
              EV_READ | EV_PERSIST, cb, me);
#else
    event_set(&tn->notify_event, tn->notify_receive_fd,
              EV_READ | EV_PERSIST, cb, me);
#endif
    event_base_set(me->base, &tn->notify_event);

    if (event_add(&tn->notify_event, 0) == -1) {
        fprintf(stderr, "Can't monitor libevent notify pipe\n");
        exit(1);
    }
}

/*
 * Set up a thread's information.
 */
static void setup_thread(LIBEVENT_THREAD *me) {
#if defined(LIBEVENT_VERSION_NUMBER) && LIBEVENT_VERSION_NUMBER >= 0x02000101
    struct event_config *ev_config;
    ev_config = event_config_new();
    event_config_set_flag(ev_config, EVENT_BASE_FLAG_NOLOCK);
    me->base = event_base_new_with_config(ev_config);

    event_config_free(ev_config);
#else
    me->base = event_init();
#endif

    if (! me->base) {
        fprintf(stderr, "Can't allocate event base\n");
        exit(1);
    }
    /* Listen for notifications from other threads */
    setup_thread_notify(me, &me->n, thread_libevent_process);
    setup_thread_notify(me, &me->ion, thread_libevent_ionotify);
    pthread_mutex_init(&me->ion_lock, NULL);
    STAILQ_INIT(&me->ion_head);

    me->ev_queue = malloc(sizeof(struct conn_queue));
    if (me->ev_queue == NULL) {
        perror("Failed to allocate memory for connection queue");
        exit(EXIT_FAILURE);
    }
    cq_init(me->ev_queue);

    if (pthread_mutex_init(&me->stats.mutex, NULL) != 0) {
        perror("Failed to initialize mutex");
        exit(EXIT_FAILURE);
    }


    me->rbuf_cache = cache_create("rbuf", READ_BUFFER_SIZE, sizeof(char *));
    if (me->rbuf_cache == NULL) {
        fprintf(stderr, "Failed to create read buffer cache\n");
        exit(EXIT_FAILURE);
    }
    // Note: we were cleanly passing in num_threads before, but this now
    // relies on settings globals too much.
    if (settings.read_buf_mem_limit) {
        int limit = settings.read_buf_mem_limit / settings.num_threads;
        if (limit < READ_BUFFER_SIZE) {
            limit = 1;
        } else {
            limit = limit / READ_BUFFER_SIZE;
        }
        cache_set_limit(me->rbuf_cache, limit);
    }

    me->io_cache = cache_create("io", sizeof(io_pending_t), sizeof(char*));
    if (me->io_cache == NULL) {
        fprintf(stderr, "Failed to create IO object cache\n");
        exit(EXIT_FAILURE);
    }
#ifdef TLS
    if (settings.ssl_enabled) {
        me->ssl_wbuf = (char *)malloc((size_t)settings.ssl_wbuf_size);
        if (me->ssl_wbuf == NULL) {
            fprintf(stderr, "Failed to allocate the SSL write buffer\n");
            exit(EXIT_FAILURE);
        }
    }
#endif
#ifdef EXTSTORE
    // me->storage is set just before this function is called.
    if (me->storage) {
        thread_io_queue_add(me, IO_QUEUE_EXTSTORE, me->storage,
            storage_submit_cb);
    }
#endif
#ifdef PROXY
    thread_io_queue_add(me, IO_QUEUE_PROXY, settings.proxy_ctx, proxy_submit_cb);

    // TODO: maybe register hooks to be called here from sub-packages? ie;
    // extstore, TLS, proxy.
    if (settings.proxy_enabled) {
        proxy_thread_init(settings.proxy_ctx, me);
    }
#endif
    thread_io_queue_add(me, IO_QUEUE_NONE, NULL, NULL);
}

/*
 * Worker thread: main event loop
 */
static void *worker_libevent(void *arg) {
    LIBEVENT_THREAD *me = arg;

    /* Any per-thread setup can happen here; memcached_thread_init() will block until
     * all threads have finished initializing.
     */
    me->l = logger_create();
    me->lru_bump_buf = item_lru_bump_buf_create();
    if (me->l == NULL || me->lru_bump_buf == NULL) {
        abort();
    }

    if (settings.drop_privileges) {
        drop_worker_privileges();
    }

    if (settings.use_io_uring) {
        /* The ring is created here, by the thread that will use it: a
         * single-issuer ring only accepts submissions from its creator. */
        memcached_thread_io_uring_init(me);
    }

    register_thread_initialized();
    if (settings.use_io_uring) {
        worker_io_uring_loop(me);
    } else while (!event_base_got_exit(me->base)) {
        int ev_ret = event_base_loop(me->base,EVLOOP_ONCE);
        if (ev_ret < 0) {
            fprintf(stderr, "Event base loop returned error: %s\n",
                    evutil_socket_error_to_string(ev_ret));
            break;
        }
        // Run IO queues after the event loop to catch things like
        // re-submissions from proxy callbacks.
        thread_io_queue_submit(me);
#ifdef PROXY
        if (me->proxy_ctx) {
            proxy_gc_poke(me);
        }
#endif
    }
    // same mechanism used to watch for all threads exiting.
    register_thread_initialized();

    event_base_free(me->base);
    return NULL;
}

// Syscalls can be expensive enough that handling a few of them once here can
// save both throughput and overall latency.
#define MAX_PIPE_EVENTS 32

// dedicated worker thread notify system for IO objects.
static void thread_libevent_ionotify(evutil_socket_t fd, short which, void *arg) {
    LIBEVENT_THREAD *me = arg;
    uint64_t ev_count = 0;
    iop_head_t head;

    STAILQ_INIT(&head);
#ifdef HAVE_EVENTFD
    if (read(fd, &ev_count, sizeof(uint64_t)) != sizeof(uint64_t)) {
        if (settings.verbose > 0)
            fprintf(stderr, "Can't read from libevent pipe\n");
        return;
    }
#else
    char buf[MAX_PIPE_EVENTS];

    ev_count = read(fd, buf, MAX_PIPE_EVENTS);
    if (ev_count == 0) {
        if (settings.verbose > 0)
            fprintf(stderr, "Can't read from libevent pipe\n");
        return;
    }
#endif

    // pull entire queue and zero the thread head.
    // need to do this after reading a syscall as we are only guaranteed to
    // get syscalls if the queue is empty.
    pthread_mutex_lock(&me->ion_lock);
    STAILQ_CONCAT(&head, &me->ion_head);
    pthread_mutex_unlock(&me->ion_lock);

    while (!STAILQ_EMPTY(&head)) {
        io_pending_t *io = STAILQ_FIRST(&head);
        STAILQ_REMOVE_HEAD(&head, iop_next);
        conn_io_queue_return(io);
    }
}


/*
 * Processes an incoming "connection event" item. This is called when
 * input arrives on the libevent wakeup pipe.
 */
static void thread_libevent_process(evutil_socket_t fd, short which, void *arg) {
    LIBEVENT_THREAD *me = arg;
    CQ_ITEM *item;
    conn *c;
    uint64_t ev_count = 0; // max number of events to loop through this run.
#ifdef HAVE_EVENTFD
    // NOTE: unlike pipe we aren't limiting the number of events per read.
    // However we do limit the number of queue pulls to what the count was at
    // the time of this function firing.
    if (read(fd, &ev_count, sizeof(uint64_t)) != sizeof(uint64_t)) {
        if (settings.verbose > 0)
            fprintf(stderr, "Can't read from libevent pipe\n");
        return;
    }
#else
    char buf[MAX_PIPE_EVENTS];

    ev_count = read(fd, buf, MAX_PIPE_EVENTS);
    if (ev_count == 0) {
        if (settings.verbose > 0)
            fprintf(stderr, "Can't read from libevent pipe\n");
        return;
    }
#endif

    for (int x = 0; x < ev_count; x++) {
        item = cq_pop(me->ev_queue);
        if (item == NULL) {
            return;
        }

        switch (item->mode) {
            case queue_new_conn:
                c = conn_new(item->sfd, item->init_state, item->event_flags,
                                   item->read_buffer_size, item->transport,
                                   me->base, item->ssl, item->conntag, item->bproto,
                                   settings.use_io_uring);
                if (c == NULL) {
                    if (IS_UDP(item->transport)) {
                        fprintf(stderr, "Can't listen for events on UDP socket\n");
                        exit(1);
                    } else {
                        if (settings.verbose > 0) {
                            fprintf(stderr, "Can't listen for events on fd %d\n",
                                item->sfd);
                        }
                        if (item->ssl) {
                            ssl_conn_close(item->ssl);
                            item->ssl = NULL;
                        }
                        close(item->sfd);
                    }
                } else {
                    c->thread = me;

                    /* With io_uring nothing watches the socket yet: run
                     * the state machine once so it queues the first recv.
                     * The worker loop submits it. */
                    if (settings.use_io_uring && !IS_UDP(c->transport)) {
                        conn_io_uring_use_zcrx(c);
                        drive_machine(c);
                    }
#ifdef TLS
                    if (settings.ssl_enabled && c->ssl != NULL) {
                        assert(c->thread && c->thread->ssl_wbuf);
                        c->ssl_wbuf = c->thread->ssl_wbuf;
                    }
#endif
                }
                break;
            case queue_pause:
                /* we were told to pause and report in */
                register_thread_initialized();
                break;
            case queue_timeout:
                /* a client socket timed out */
                conn_close_idle(conns[item->sfd]);
                break;
            case queue_redispatch:
                /* a side thread redispatched a client connection */
                conn_worker_readd(conns[item->sfd]);
                break;
            case queue_stop:
                /* asked to stop */
                event_base_loopexit(me->base, NULL);
                break;
#ifdef PROXY
            case queue_proxy_reload:
                proxy_worker_reload(settings.proxy_ctx, me);
                break;
#endif
        }

        cqi_free(me->ev_queue, item);
    }
}

// Interface is slightly different on various platforms.
// On linux, at least, the len limit is 16 bytes.
#define THR_NAME_MAXLEN 16
void thread_setname(pthread_t thread, const char *name) {
assert(strlen(name) < THR_NAME_MAXLEN);
#if defined(__linux__) && defined(HAVE_PTHREAD_SETNAME_NP)
pthread_setname_np(thread, name);
#endif
}
#undef THR_NAME_MAXLEN

// NOTE: need better encapsulation.
// used by the proxy module to iterate the worker threads.
LIBEVENT_THREAD *get_worker_thread(int id) {
    return &threads[id];
}

/* Which thread we assigned a connection to most recently. */
static int last_thread = -1;

/* Last thread we assigned to a connection based on napi_id */
static int last_thread_by_napi_id = -1;
/* Connections go to the worker that owns their receive queue, see
 * select_thread_by_zcrx_queue(). */
static bool zcrx_by_queue = false;
static LIBEVENT_THREAD *select_thread_by_zcrx_queue(int sfd);

static LIBEVENT_THREAD *select_thread_round_robin(void)
{
    int tid = (last_thread + 1) % settings.num_threads;

    last_thread = tid;

    return threads + tid;
}

static void reset_threads_napi_id(void)
{
    LIBEVENT_THREAD *thread;
    int i;

    for (i = 0; i < settings.num_threads; i++) {
         thread = threads + i;
         thread->napi_id = 0;
    }

    last_thread_by_napi_id = -1;
}

/* Select a worker thread based on the NAPI ID of an incoming connection
 * request. NAPI ID is a globally unique ID that identifies a NIC RX queue
 * on which a flow is received.
 */
static LIBEVENT_THREAD *select_thread_by_napi_id(int sfd)
{
    LIBEVENT_THREAD *thread;
    int napi_id, err, i;
    socklen_t len;
    int tid = -1;

    len = sizeof(socklen_t);
    err = getsockopt(sfd, SOL_SOCKET, SO_INCOMING_NAPI_ID, &napi_id, &len);
    if ((err == -1) || (napi_id == 0)) {
        STATS_LOCK();
        stats.round_robin_fallback++;
        STATS_UNLOCK();
        return select_thread_round_robin();
    }

select:
    for (i = 0; i < settings.num_threads; i++) {
         thread = threads + i;
         if (last_thread_by_napi_id < i) {
             thread->napi_id = napi_id;
             last_thread_by_napi_id = i;
             tid = i;
             break;
         }
         if (thread->napi_id == napi_id) {
             tid = i;
             break;
         }
    }

    if (tid == -1) {
        STATS_LOCK();
        stats.unexpected_napi_ids++;
        STATS_UNLOCK();
        reset_threads_napi_id();
        goto select;
    }

    return threads + tid;
}

/*
 * Dispatches a new connection to another thread. This is only ever called
 * from the main thread, either during initialization (for UDP) or because
 * of an incoming connection.
 */
void dispatch_conn_new(int sfd, enum conn_states init_state, int event_flags,
                       int read_buffer_size, enum network_transport transport, void *ssl,
                       uint64_t conntag, enum protocol bproto) {
    CQ_ITEM *item = NULL;
    LIBEVENT_THREAD *thread;

    if (zcrx_by_queue && transport == tcp_transport)
        thread = select_thread_by_zcrx_queue(sfd);
    else if (!settings.num_napi_ids)
        thread = select_thread_round_robin();
    else
        thread = select_thread_by_napi_id(sfd);

    item = cqi_new(thread->ev_queue);
    if (item == NULL) {
        close(sfd);
        /* given that malloc failed this may also fail, but let's try */
        fprintf(stderr, "Failed to allocate memory for connection object\n");
        return;
    }

    item->sfd = sfd;
    item->init_state = init_state;
    item->event_flags = event_flags;
    item->read_buffer_size = read_buffer_size;
    item->transport = transport;
    item->mode = queue_new_conn;
    item->ssl = ssl;
    item->conntag = conntag;
    item->bproto = bproto;

    MEMCACHED_CONN_DISPATCH(sfd, (int64_t)thread->thread_id);
    notify_worker(thread, item);
}

/*
 * Re-dispatches a connection back to the original thread. Can be called from
 * any side thread borrowing a connection.
 */
void redispatch_conn(conn *c) {
    notify_worker_fd(c->thread, c->sfd, queue_redispatch);
}

void timeout_conn(conn *c) {
    notify_worker_fd(c->thread, c->sfd, queue_timeout);
}
#ifdef PROXY
void proxy_reload_notify(LIBEVENT_THREAD *t) {
    notify_worker_fd(t, 0, queue_proxy_reload);
}
#endif

void return_io_pending(io_pending_t *io) {
    bool do_notify = false;
    LIBEVENT_THREAD *t = io->thread;
    pthread_mutex_lock(&t->ion_lock);
    if (STAILQ_EMPTY(&t->ion_head)) {
        do_notify = true;
    }
    STAILQ_INSERT_TAIL(&t->ion_head, io, iop_next);
    pthread_mutex_unlock(&t->ion_lock);

    // skip the syscall if there was already data in the queue, as it's
    // already been notified.
    if (do_notify) {
#ifdef HAVE_EVENTFD
        uint64_t u = 1;
        if (write(t->ion.notify_event_fd, &u, sizeof(uint64_t)) != sizeof(uint64_t)) {
            perror("failed writing to worker eventfd");
            /* TODO: This is a fatal problem. Can it ever happen temporarily? */
        }
#else
        char buf[1] = "c";
        if (write(t->ion.notify_send_fd, buf, 1) != 1) {
            perror("Failed writing to notify pipe");
            /* TODO: This is a fatal problem. Can it ever happen temporarily? */
        }
#endif
    }
}

/* This misses the allow_new_conns flag :( */
void sidethread_conn_close(conn *c) {
    if (settings.verbose > 1)
        fprintf(stderr, "<%d connection closing from side thread.\n", c->sfd);

    c->state = conn_closing;
    // redispatch will see closing flag and properly close connection.
    redispatch_conn(c);
    return;
}

/********************************* ITEM ACCESS *******************************/

/*
 * Allocates a new item.
 */
item *item_alloc(const char *key, size_t nkey, client_flags_t flags, rel_time_t exptime, int nbytes) {
    item *it;
    /* do_item_alloc handles its own locks */
    it = do_item_alloc(key, nkey, flags, exptime, nbytes);
    return it;
}

/*
 * Returns an item if it hasn't been marked as expired,
 * lazy-expiring as needed.
 */
item *item_get(const char *key, const size_t nkey, LIBEVENT_THREAD *t, const bool do_update) {
    item *it;
    uint32_t hv;
    hv = hash(key, nkey);
    item_lock(hv);
    it = do_item_get(key, nkey, hv, t, do_update);
    item_unlock(hv);
    return it;
}

// returns an item with the item lock held.
// lock will still be held even if return is NULL, allowing caller to replace
// an item atomically if desired.
item *item_get_locked(const char *key, const size_t nkey, LIBEVENT_THREAD *t, const bool do_update, uint32_t *hv) {
    item *it;
    *hv = hash(key, nkey);
    item_lock(*hv);
    it = do_item_get(key, nkey, *hv, t, do_update);
    return it;
}

item *item_touch(const char *key, size_t nkey, uint32_t exptime, LIBEVENT_THREAD *t) {
    item *it;
    uint32_t hv;
    hv = hash(key, nkey);
    item_lock(hv);
    it = do_item_touch(key, nkey, exptime, hv, t);
    item_unlock(hv);
    return it;
}

/*
 * Decrements the reference count on an item and adds it to the freelist if
 * needed.
 */
void item_remove(item *item) {
    uint32_t hv;
    hv = hash(ITEM_key(item), item->nkey);

    item_lock(hv);
    do_item_remove(item);
    item_unlock(hv);
}

/*
 * Replaces one item with another in the hashtable.
 * Unprotected by a mutex lock since the core server does not require
 * it to be thread-safe.
 */
int item_replace(item *old_it, item *new_it, const uint32_t hv, const uint64_t cas_in) {
    return do_item_replace(old_it, new_it, hv, cas_in);
}

/*
 * Unlinks an item from the LRU and hashtable.
 */
void item_unlink(item *item) {
    uint32_t hv;
    hv = hash(ITEM_key(item), item->nkey);
    item_lock(hv);
    do_item_unlink(item, hv);
    item_unlock(hv);
}

/*
 * Does arithmetic on a numeric item value.
 */
enum delta_result_type add_delta(LIBEVENT_THREAD *t, const char *key,
                                 const size_t nkey, bool incr,
                                 const int64_t delta, char *buf,
                                 uint64_t *cas) {
    enum delta_result_type ret;
    uint32_t hv;

    hv = hash(key, nkey);
    item_lock(hv);
    ret = do_add_delta(t, key, nkey, incr, delta, buf, cas, hv, NULL);
    item_unlock(hv);
    return ret;
}

/*
 * Stores an item in the cache (high level, obeys set/add/replace semantics)
 */
enum store_item_type store_item(item *item, int comm, LIBEVENT_THREAD *t, int *nbytes, uint64_t *cas, const uint64_t cas_in, bool cas_stale) {
    enum store_item_type ret;
    uint32_t hv;

    hv = hash(ITEM_key(item), item->nkey);
    item_lock(hv);
    ret = do_store_item(item, comm, t, hv, nbytes, cas, cas_in, cas_stale);
    item_unlock(hv);
    return ret;
}

/******************************* GLOBAL STATS ******************************/

void STATS_LOCK(void) {
    pthread_mutex_lock(&stats_lock);
}

void STATS_UNLOCK(void) {
    pthread_mutex_unlock(&stats_lock);
}

void threadlocal_stats_reset(void) {
    int ii;
    for (ii = 0; ii < settings.num_threads; ++ii) {
        pthread_mutex_lock(&threads[ii].stats.mutex);
#define X(name) threads[ii].stats.name = 0;
        THREAD_STATS_FIELDS
#ifdef EXTSTORE
        EXTSTORE_THREAD_STATS_FIELDS
#endif
#ifdef PROXY
        PROXY_THREAD_STATS_FIELDS
#endif
#undef X

        memset(&threads[ii].stats.slab_stats, 0,
                sizeof(threads[ii].stats.slab_stats));
        memset(&threads[ii].stats.lru_hits, 0,
                sizeof(uint64_t) * POWER_LARGEST);

        pthread_mutex_unlock(&threads[ii].stats.mutex);
    }
}

void threadlocal_stats_aggregate(struct thread_stats *stats) {
    int ii, sid;

    /* The struct has a mutex, but we can safely set the whole thing
     * to zero since it is unused when aggregating. */
    memset(stats, 0, sizeof(*stats));

    for (ii = 0; ii < settings.num_threads; ++ii) {
        pthread_mutex_lock(&threads[ii].stats.mutex);
#define X(name) stats->name += threads[ii].stats.name;
        THREAD_STATS_FIELDS
#ifdef EXTSTORE
        EXTSTORE_THREAD_STATS_FIELDS
#endif
#ifdef PROXY
        PROXY_THREAD_STATS_FIELDS
#endif
#undef X

        for (sid = 0; sid < MAX_NUMBER_OF_SLAB_CLASSES; sid++) {
#define X(name) stats->slab_stats[sid].name += \
            threads[ii].stats.slab_stats[sid].name;
            SLAB_STATS_FIELDS
#undef X
        }

        for (sid = 0; sid < POWER_LARGEST; sid++) {
            stats->lru_hits[sid] +=
                threads[ii].stats.lru_hits[sid];
            stats->slab_stats[CLEAR_LRU(sid)].get_hits +=
                threads[ii].stats.lru_hits[sid];
        }

        stats->read_buf_count += threads[ii].rbuf_cache->total;
        stats->read_buf_bytes += threads[ii].rbuf_cache->total * READ_BUFFER_SIZE;
        stats->read_buf_bytes_free += threads[ii].rbuf_cache->freecurr * READ_BUFFER_SIZE;
        pthread_mutex_unlock(&threads[ii].stats.mutex);
    }
}

void slab_stats_aggregate(struct thread_stats *stats, struct slab_stats *out) {
    int sid;

    memset(out, 0, sizeof(*out));

    for (sid = 0; sid < MAX_NUMBER_OF_SLAB_CLASSES; sid++) {
#define X(name) out->name += stats->slab_stats[sid].name;
        SLAB_STATS_FIELDS
#undef X
    }
}

static void memcached_thread_notify_init(struct thread_notify *tn) {
#ifdef HAVE_EVENTFD
        tn->notify_event_fd = eventfd(0, EFD_NONBLOCK);
        if (tn->notify_event_fd == -1) {
            perror("failed creating eventfd for worker thread");
            exit(1);
        }
#else
        int fds[2];
        if (pipe(fds)) {
            perror("Can't create notify pipe");
            exit(1);
        }

        tn->notify_receive_fd = fds[0];
        tn->notify_send_fd = fds[1];
#endif
}

// Get the pointer to a provided buffer by its ID
char *io_uring_buf_get_ptr(LIBEVENT_THREAD *t, int buf_id) {
    if (buf_id < 0 || buf_id >= t->io_uring_buf_count) {
        return NULL;
    }
    return t->io_uring_buf_mem + ((size_t)buf_id * IO_URING_REGISTERED_BUFFER_SIZE);
}

// Recycle a buffer back to the provided buffer ring
void io_uring_buf_recycle(LIBEVENT_THREAD *t, int buf_id) {
    char *buf_ptr = io_uring_buf_get_ptr(t, buf_id);
    if (!buf_ptr || !t->buf_ring) {
        return;
    }
    io_uring_buf_ring_add(t->buf_ring, buf_ptr, IO_URING_REGISTERED_BUFFER_SIZE,
                          buf_id, t->io_uring_buf_mask, 0);
    io_uring_buf_ring_advance(t->buf_ring, 1);
    t->buf_recycled++;
}

/* Hand out an SQE, submitting what is queued if the submission ring is full. */
struct io_uring_sqe *thread_io_uring_get_sqe(LIBEVENT_THREAD *t) {
    struct io_uring_sqe *sqe = io_uring_get_sqe(t->ring);
    if (sqe == NULL) {
        thread_io_uring_flush(t);
        sqe = io_uring_get_sqe(t->ring);
        if (sqe == NULL) {
            fprintf(stderr, "[io_uring] no free SQE after a submit\n");
            abort();
        }
    }
    return sqe;
}

/* Submit everything queued without waiting. The kernel copies msghdrs and
 * iovecs while submitting, so the scratch iovecs are free again. */
void thread_io_uring_flush(LIBEVENT_THREAD *t) {
    int ret = io_uring_submit(t->ring);
    if (ret < 0 && ret != -EINTR && ret != -EBUSY) {
        fprintf(stderr, "[io_uring] thread %d submit failed: %s\n",
                t->thread_baseid, strerror(-ret));
    }
    t->io_iov_used = 0;
}

/* A "quiet" send is a non-blocking sendmsg whose completion is posted only
 * when it does not send everything: MSG_DONTWAIT makes it finish while it is
 * being submitted, MSG_WAITALL turns a short send into a failure, and
 * IOSQE_CQE_SKIP_SUCCESS suppresses the completion of a success. A response
 * that fits the socket buffer, which is nearly all of them, then costs no
 * completion and no extra trip through io_uring_enter().
 *
 * Check that this kernel behaves that way: a send that fits must be silent
 * and one that does not fit must report how far it got. */
static bool thread_io_uring_probe_quiet_send(struct io_uring *ring) {
    int sv[2], sndbuf = 4096;
    bool ok = false;
    struct io_uring_cqe *cqe;
    struct io_uring_sqe *sqe;
    size_t big = 1024 * 1024;
    char *buf;

    if (!(ring->features & IORING_FEAT_CQE_SKIP)) return false;
    if (socketpair(AF_UNIX, SOCK_STREAM, 0, sv) == -1) return false;
    setsockopt(sv[0], SOL_SOCKET, SO_SNDBUF, &sndbuf, sizeof(sndbuf));
    buf = calloc(1, big);
    if (buf == NULL) goto done;

    if ((sqe = io_uring_get_sqe(ring)) == NULL) goto done;
    io_uring_prep_send(sqe, sv[0], buf, 16, MSG_NOSIGNAL | MSG_DONTWAIT | MSG_WAITALL);
    sqe->flags |= IOSQE_CQE_SKIP_SUCCESS;
    io_uring_sqe_set_data64(sqe, 1);
    io_uring_submit_and_get_events(ring);
    if (io_uring_peek_cqe(ring, &cqe) == 0) {
        io_uring_cqe_seen(ring, cqe);
        goto done;                      /* a success was reported */
    }

    if ((sqe = io_uring_get_sqe(ring)) == NULL) goto done;
    io_uring_prep_send(sqe, sv[0], buf, big, MSG_NOSIGNAL | MSG_DONTWAIT | MSG_WAITALL);
    sqe->flags |= IOSQE_CQE_SKIP_SUCCESS;
    io_uring_sqe_set_data64(sqe, 2);
    io_uring_submit_and_get_events(ring);
    if (io_uring_peek_cqe(ring, &cqe) == 0) {
        ok = cqe->user_data == 2 && cqe->res < (int)big &&
             (cqe->res > 0 || cqe->res == -EAGAIN);
        io_uring_cqe_seen(ring, cqe);
    }
done:
    free(buf);
    close(sv[0]);
    close(sv[1]);
    return ok;
}

/* Watch one of the worker's notify fds through the ring. libevent still owns
 * the fd and its callback; the ring only tells us when to run libevent. */
static void thread_io_uring_watch_notify(LIBEVENT_THREAD *me, int fd) {
    struct io_uring_sqe *sqe = thread_io_uring_get_sqe(me);
    io_uring_prep_poll_multishot(sqe, fd, POLLIN);
    io_uring_sqe_set_data64(sqe, ((uint64_t)fd << 8) | (IOU_AUX_NOTIFY << 2) | IOU_OP_AUX);
}

#ifdef HAVE_EVENTFD
#define NOTIFY_FD(tn) ((tn)->notify_event_fd)
#else
#define NOTIFY_FD(tn) ((tn)->notify_receive_fd)
#endif

/*
 * Worker loop when io_uring is in use. One io_uring_enter() per iteration
 * submits everything the previous iteration queued (sends, re-armed recvs)
 * and waits for completions.
 */
static void worker_io_uring_loop(LIBEVENT_THREAD *me) {
    struct io_uring *ring = me->ring;
    struct io_uring_cqe *cqe;

    thread_io_uring_watch_notify(me, NOTIFY_FD(&me->n));
    thread_io_uring_watch_notify(me, NOTIFY_FD(&me->ion));

    while (!event_base_got_exit(me->base)) {
        /* A quiet send is only accounted (its items and response objects
         * released) when this thread next comes back from the kernel. Make
         * sure that happens soon even if no client has anything to say: one
         * timeout, armed again at most once per period. */
        if (me->io_nquiet > 0 && !me->io_settle_armed) {
            struct io_uring_sqe *sqe = thread_io_uring_get_sqe(me);
            me->io_settle_ts[0] = 0;
            me->io_settle_ts[1] = IO_URING_SETTLE_MS * 1000000LL;
            io_uring_prep_timeout(sqe, (struct __kernel_timespec *)me->io_settle_ts, 0, 0);
            io_uring_sqe_set_data64(sqe, (IOU_AUX_SETTLE << 2) | IOU_OP_AUX);
            me->io_settle_armed = true;
        }

        int ret = io_uring_submit_and_wait(ring, 1);
        me->io_iov_used = 0;
        if (ret < 0 && ret != -EINTR && ret != -EBUSY && ret != -ETIME) {
            fprintf(stderr, "[io_uring] thread %d submit_and_wait failed: %s\n",
                    me->thread_baseid, strerror(-ret));
            break;
        }

        /* Sends first: a connection's send is accounted before its next
         * request, which may be among the completions, is handled. */
        conn_io_uring_settle_quiet(me);

        unsigned int head;
        unsigned int seen = 0;
        bool run_libevent = false;
        io_uring_for_each_cqe(ring, head, cqe) {
            uint64_t ud = cqe->user_data;
            seen++;
            if ((ud & 3) == IOU_OP_AUX) {
                unsigned int what = (ud >> 2) & 63;
                if (what == IOU_AUX_NOTIFY) {
                    run_libevent = true;
                    if (!(cqe->flags & IORING_CQE_F_MORE)) {
                        /* the multishot poll ended, arm it again */
                        thread_io_uring_watch_notify(me, (int)(ud >> 8));
                    }
                } else if (what == IOU_AUX_SETTLE) {
                    me->io_settle_armed = false;
                } else if (what == IOU_AUX_ZCRX_EVENT) {
                    /* the card wanted a buffer and the area had none:
                     * packets were dropped */
                    if (cqe->res == ZCRX_EVENT_ALLOC_FAIL_V75) {
                        me->zcrx_alloc_fail++;
                    }
                    me->zcrx_event_fired = true;
                }
                continue;
            }
            conn_io_uring_complete(me, ud, cqe->res, cqe->flags,
                                   me->zcrx_on && (ud & 3) == IOU_OP_IN && (ud & IOU_FLAG_RXZC) ?
                                   ((struct io_uring_zcrx_cqe *)(cqe + 1))->off : 0);
        }
        io_uring_cq_advance(ring, seen);
        me->io_last_batch = seen;
        if (me->zcrx_on || me->rx_multishot) {
            conn_io_uring_zcrx_run(me);
            if (me->zcrx_on) {
                thread_zcrx_flush(me);
                if (me->zcrx_event_fired) {
                    /* after the fragments of this trip went back */
                    thread_zcrx_rearm_event(me);
                }
            }
        }

        if (run_libevent) {
            /* A notify fd fired: let libevent run its callback (new
             * connections, IO returns, stop requests). */
            event_base_loop(me->base, EVLOOP_NONBLOCK);
        }

        // Run IO queues after the event loop to catch things like
        // re-submissions from proxy callbacks.
        thread_io_queue_submit(me);
    }
}

// Cleanup io_uring provided buffers for a thread
void memcached_thread_io_uring_cleanup(LIBEVENT_THREAD *me) {
    if (me->ring == NULL) {
        return;
    }
    /* Closing the ring releases the buffer ring registration with it. */
    io_uring_queue_exit(me->ring);
    free(me->ring);
    me->ring = NULL;
    me->buf_ring = NULL;
    free(me->io_iovs);
    me->io_iovs = NULL;
    free(me->io_quiet);
    me->io_quiet = NULL;
}

/* ---- zero-copy receive (zcrx): -o io_uring_zcrx=<interface>:<first rx
 * queue>[:<area MB>[:<buffer bytes>]] ----
 *
 * Worker n takes receive queue first + n of the network card and gives it a
 * memory area to put packet payloads in; see the comment above
 * tcp_read_zcrx() in memcached.c for what happens with them.
 *
 * What has to be arranged outside, see scripts/zcrx-nic-setup.sh:
 *  - header/data split on the card, and with mlx5 hardware GRO;
 *  - the connections of this server steered to those queues, one queue per
 *    worker, and all others kept off them;
 *  - CAP_NET_ADMIN, and a locked-memory limit above workers x area size (or
 *    CAP_IPC_LOCK).
 * Each connection is then served by the worker that owns the queue it
 * arrives on, see select_thread_by_zcrx_queue(). Data that reaches a
 * connection any other way (loopback, another card) is copied into the area
 * by the kernel, which still works and is counted. */
struct zcrx_ifq_reg_v75 {       /* the kernel's struct as of Linux 7.2; liburing's copy is older */
    __u32 if_idx;
    __u32 if_rxq;
    __u32 rq_entries;
    __u32 flags;
    __u64 area_ptr;
    __u64 region_ptr;
    struct io_uring_zcrx_offsets offsets;
    __u32 zcrx_id;
    __u32 rx_buf_len;
    __u64 event_desc;
    __u64 __resv[2];
};
struct zcrx_event_desc_v75 {
    __u64 user_data;
    __u32 type_mask;
    __u32 flags;                /* 1: stats_offset is valid */
    __u64 stats_offset;
    __u64 __resv2[9];
};
struct zcrx_ctrl_v75 {          /* argument of IORING_REGISTER_ZCRX_CTRL */
    __u32 zcrx_id;
    __u32 op;
    __u64 __resv[2];
    __u32 event_type;           /* for ZCRX_CTRL_ARM_EVENT; unused otherwise */
    __u32 __resv2[11];
};
#define ZCRX_REG_NODEV_V75 2            /* registration flag: no network card, the kernel copies */
#define ZCRX_REGISTER_CTRL_V75 36       /* IORING_REGISTER_ZCRX_CTRL */
#define ZCRX_CTRL_FLUSH_RQ_V75 0
#define ZCRX_CTRL_ARM_EVENT_V75 2
#define ZCRX_DEFAULT_AREA_MB 256
#define ZCRX_DEFAULT_BUF 16384

struct zcrx_spec {
    char ifname[IF_NAMESIZE];
    bool nodev;
    unsigned first, area_mb, buf_len;
};

/* Returns NULL if 'spec' is well formed, else what is wrong with it. */
static const char *zcrx_spec_parse(const char *spec, struct zcrx_spec *out) {
    const char *colon = strchr(spec, ':');
    size_t page = sysconf(_SC_PAGESIZE);
    size_t iflen = colon ? (size_t)(colon - spec) : strlen(spec);
    memset(out, 0, sizeof(*out));
    out->area_mb = ZCRX_DEFAULT_AREA_MB;
    out->buf_len = ZCRX_DEFAULT_BUF;
    /* "nodev" instead of an interface, for testing: no receive queue is
     * involved, the kernel copies everything it receives into the area, and
     * it only takes returned fragments back when told to. */
    if (iflen == 0 || iflen >= sizeof(out->ifname) || (colon == NULL && strcmp(spec, "nodev") != 0)) {
        return "expected <interface>:<first rx queue>[:<area MB>[:<buffer bytes>]]";
    }
    memcpy(out->ifname, spec, iflen);
    if (colon != NULL) {
        sscanf(colon + 1, "%u:%u:%u", &out->first, &out->area_mb, &out->buf_len);
    }
    out->nodev = strcmp(out->ifname, "nodev") == 0;
    if (!out->nodev && if_nametoindex(out->ifname) == 0) {
        return "no such interface";
    }
    if (out->area_mb < 2 || out->area_mb > 65536) {
        return "the area has to be between 2 and 65536 MB";
    }
    if (out->buf_len < page || (out->buf_len & (out->buf_len - 1)) != 0 || out->buf_len > (2u << 20)) {
        return "the buffer size has to be a power of two between the page size and 2 MB";
    }
    if (out->nodev) {
        out->buf_len = page; /* the only size the kernel takes without a card */
    }
    out->area_mb = (out->area_mb + 1) & ~1u;
    return NULL;
}

const char *io_uring_zcrx_check(const char *spec) {
    struct zcrx_spec sp;
    return zcrx_spec_parse(spec, &sp);
}

/* Totals over the workers, read without their cooperation: counters only. */
void io_uring_zcrx_totals(struct io_uring_zcrx_totals *out) {
    memset(out, 0, sizeof(*out));
    for (int i = 0; i < settings.num_threads; i++) {
        LIBEVENT_THREAD *t = &threads[i];
        if (!t->zcrx_on) {
            continue;
        }
        out->threads++;
        out->buf_len = t->zcrx_buf_len;
        out->frags += t->zcrx_frags;
        out->bytes += t->zcrx_bytes;
        out->alloc_fail += t->zcrx_alloc_fail;
        out->pauses += t->zcrx_pauses;
        if (t->zcrx_stats != NULL) {
            out->copied_frags += t->zcrx_stats[0];
            out->copied_bytes += t->zcrx_stats[1];
        }
        for (int b = 0; b < IO_ZCRX_HIST; b++) {
            out->hist[b] += t->zcrx_hist[b];
        }
    }
}

/* At exit: what became of the zero-copy sends (MEMCACHED_IO_URING_ZC) and
 * receives. */
static void thread_io_uring_zc_report(void) {
    uint64_t sends = 0, notifs = 0, copied = 0;
    struct io_uring_zcrx_totals z;
    for (int i = 0; i < settings.num_threads; i++) {
        sends += threads[i].io_zc_sends;
        notifs += threads[i].io_zc_notifs;
        copied += threads[i].io_zc_copied;
    }
    io_uring_zcrx_totals(&z);
    if (sends > 0) {
        fprintf(stderr, "io_uring zero-copy sends: %llu queued, %llu notifications, %llu copied by the kernel\n",
                (unsigned long long)sends, (unsigned long long)notifs, (unsigned long long)copied);
    }
    if (z.threads > 0 && (z.frags > 0 || settings.verbose > 0)) {
        fprintf(stderr, "io_uring zero-copy receive on %d threads: %llu fragments, %llu bytes (%.0f per fragment), "
                "of which the kernel copied %llu fragments, %llu bytes; area exhausted %llu times; "
                "receives paused %llu times; fragments by size (64 bytes, doubling):", z.threads,
                (unsigned long long)z.frags, (unsigned long long)z.bytes, z.frags ? (double)z.bytes / z.frags : 0.0,
                (unsigned long long)z.copied_frags, (unsigned long long)z.copied_bytes,
                (unsigned long long)z.alloc_fail, (unsigned long long)z.pauses);
        for (int b = 0; b < IO_ZCRX_HIST; b++) {
            fprintf(stderr, "%s%llu", b ? "," : " ", (unsigned long long)z.hist[b]);
        }
        fprintf(stderr, "\n");
    }
}

/* Memory for the receive area, 'len' bytes aligned to 2 MB. Buffers larger
 * than a page need memory that is physically contiguous at that size: huge
 * pages from the pool if the administrator reserved some, else transparent
 * huge pages if the kernel hands them out. Whether that worked shows when
 * the area is registered. */
static char *zcrx_area_alloc(size_t len, bool want_huge) {
    const size_t huge = 2u << 20;
    char *area = MAP_FAILED;
    if (want_huge) {
        area = mmap(NULL, len, PROT_READ | PROT_WRITE, MAP_ANONYMOUS | MAP_PRIVATE | MAP_HUGETLB, -1, 0);
    }
    if (area == MAP_FAILED) {
        char *raw = mmap(NULL, len + huge, PROT_READ | PROT_WRITE, MAP_ANONYMOUS | MAP_PRIVATE, -1, 0);
        if (raw == MAP_FAILED) {
            return NULL;
        }
        area = (char *)(((uintptr_t)raw + huge - 1) & ~(uintptr_t)(huge - 1));
        if (area > raw) {
            munmap(raw, area - raw);
        }
        if (area + len < raw + len + huge) {
            munmap(area + len, (raw + len + huge) - (area + len));
        }
        if (want_huge) {
            madvise(area, len, MADV_HUGEPAGE);
        }
    }
    memset(area, 0, len);
    return area;
}

static const char *zcrx_hint(int err) {
    switch (err) {
    case EPERM: return "CAP_NET_ADMIN is needed";
    case ENODEV: return "no such interface";
    case ENOMEM: return "the areas count against the locked-memory limit (ulimit -l) unless the process has CAP_IPC_LOCK";
    case EOPNOTSUPP: return "the kernel or the driver cannot do it on this queue";
    case EBUSY:
    case EEXIST: return "the queue is already in use for zero-copy receive or AF_XDP";
    case EINVAL:
    case ERANGE: return "check that the queue exists and that header/data split is on "
                        "(ethtool -G <if> tcp-data-split on; mlx5 also wants ethtool -K <if> rx-gro-hw on)";
    default: return "see scripts/zcrx-nic-setup.sh";
    }
}

/* Runs in the worker, after its ring was created. The option was asked for
 * explicitly and connections cannot be served half way (a worker without
 * its queue's area cannot read what arrives there), so failure ends the
 * server. */
static void thread_io_uring_zcrx_setup(LIBEVENT_THREAD *me, const char *spec) {
    struct zcrx_spec sp;
    size_t page = sysconf(_SC_PAGESIZE);
    const char *bad = zcrx_spec_parse(spec, &sp);
    if (bad != NULL) {
        fprintf(stderr, "io_uring_zcrx=%s: %s\n", spec, bad);
        exit(EXIT_FAILURE);
    }
    unsigned ifindex = sp.nodev ? 0 : if_nametoindex(sp.ifname);
    unsigned rxq = sp.nodev ? 0 : sp.first + me->thread_baseid;

    size_t area_len = (size_t)sp.area_mb << 20;
    unsigned rq_entries = 1;
    while (rq_entries < area_len / page) rq_entries <<= 1;
    if (rq_entries > 32768) rq_entries = 32768;
    /* the queue, a page for its header, and a page for the kernel's counters */
    size_t rq_len = ((rq_entries * sizeof(struct io_uring_zcrx_rqe) + page - 1) & ~(page - 1)) + 2 * page;
    char *rq = mmap(NULL, rq_len, PROT_READ | PROT_WRITE, MAP_ANONYMOUS | MAP_PRIVATE, -1, 0);
    char *area = zcrx_area_alloc(area_len, sp.buf_len > page);
    if (area == NULL || rq == MAP_FAILED) {
        fprintf(stderr, "Thread %d: zero-copy receive: mmap: %s\n", me->thread_baseid, strerror(errno));
        exit(EXIT_FAILURE);
    }

    /* Up to six attempts: with the buffer size asked for, then with pages;
     * each first with the kernel's counters and its "area exhausted" event
     * (Linux 7.2), then with the counters only, then with neither. Only
     * failures that another form of the request can cure are tried again. */
    int ret = -EINVAL;
    unsigned try_len = sp.buf_len;
    struct zcrx_ifq_reg_v75 reg;
    struct io_uring_zcrx_area_reg area_reg;
    for (int attempt = 0; attempt < 6; attempt++) {
        struct io_uring_region_desc region;
        struct zcrx_event_desc_v75 ev;
        int extras = 2 - attempt % 3;
        if (attempt >= 3 && sp.buf_len == page) {
            break;
        }
        try_len = attempt < 3 ? sp.buf_len : page;
        memset(&area_reg, 0, sizeof(area_reg));
        area_reg.addr = (__u64)(unsigned long)area;
        area_reg.len = area_len;
        memset(&region, 0, sizeof(region));
        region.user_addr = (__u64)(unsigned long)rq;
        region.size = rq_len;
        region.flags = IORING_MEM_REGION_TYPE_USER;
        memset(&ev, 0, sizeof(ev));
        ev.user_data = (IOU_AUX_ZCRX_EVENT << 2) | IOU_OP_AUX;
        ev.type_mask = (sp.nodev || extras < 2) ? 0 : 1u << ZCRX_EVENT_ALLOC_FAIL_V75;
        ev.flags = 1;
        ev.stats_offset = rq_len - page;
        memset(&reg, 0, sizeof(reg));
        reg.if_idx = ifindex;
        reg.if_rxq = rxq;
        reg.flags = sp.nodev ? ZCRX_REG_NODEV_V75 : 0;
        reg.rq_entries = rq_entries;
        reg.area_ptr = (__u64)(unsigned long)&area_reg;
        reg.region_ptr = (__u64)(unsigned long)&region;
        /* a page-sized request is spelled 0, which every kernel with zcrx takes */
        reg.rx_buf_len = try_len > page ? try_len : 0;
        if (extras) reg.event_desc = (__u64)(unsigned long)&ev;
        ret = io_uring_register_ifq(me->ring, (struct io_uring_zcrx_ifq_reg *)&reg);
        if (ret == 0) {
            me->zcrx_stats = extras ? (uint64_t *)(rq + rq_len - page) : NULL;
            break;
        }
        if (ret != -EINVAL && ret != -ERANGE && ret != -EOPNOTSUPP) {
            break;
        }
    }
    if (ret != 0) {
        fprintf(stderr, "Thread %d: zero-copy receive on %s queue %u could not be set up: %s (%s)\n",
                me->thread_baseid, sp.ifname, rxq, strerror(-ret), zcrx_hint(-ret));
        exit(EXIT_FAILURE);
    }
    me->zcrx_id = reg.zcrx_id;
    me->zcrx_area = area;
    me->zcrx_token = area_reg.rq_area_token;
    me->zcrx_rqes = (struct io_uring_zcrx_rqe *)(rq + reg.offsets.rqes);
    me->zcrx_khead = (unsigned *)(rq + reg.offsets.head);
    me->zcrx_ktail = (unsigned *)(rq + reg.offsets.tail);
    me->zcrx_rq_entries = reg.rq_entries;
    me->zcrx_rq_tail = 0;
    me->zcrx_dirty = false;
    me->zcrx_nodev = sp.nodev;
    me->zcrx_ifindex = ifindex;
    me->zcrx_rxq = rxq;
    me->zcrx_buf_len = try_len;
    me->zcrx_area_mb = sp.area_mb;
    me->zcrx_backlog = NULL;
    me->zcrx_nbacklog = me->zcrx_backlog_cap = 0;
    /* Fragments waiting on connections pin their buffers: a quarter of the
     * area's buffers waiting is where connections are held short. */
    me->zcrx_queued_high = (int)((area_len / try_len) / 4);
    me->zcrx_on = true;
    if (settings.verbose > 0 || try_len != sp.buf_len) {
        fprintf(stderr, "Thread %d: zero-copy receive on %s queue %u, %u MB, buffers of %u bytes%s\n",
                me->thread_baseid, sp.ifname, rxq, sp.area_mb, try_len,
                try_len != sp.buf_len ? " (the size asked for was refused: the area needs huge pages for it, "
                                        "and the driver has to support it)" : "");
    }
}

/* The kernel reports an exhausted area once and then stays silent until the
 * event is armed again. */
static void thread_zcrx_rearm_event(LIBEVENT_THREAD *me) {
    struct zcrx_ctrl_v75 ctrl;
    memset(&ctrl, 0, sizeof(ctrl));
    ctrl.zcrx_id = me->zcrx_id;
    ctrl.op = ZCRX_CTRL_ARM_EVENT_V75;
    ctrl.event_type = ZCRX_EVENT_ALLOC_FAIL_V75;
    io_uring_register(me->ring->ring_fd, ZCRX_REGISTER_CTRL_V75, &ctrl, 0);
    me->zcrx_event_fired = false;
}

/* ---- which worker owns the queue a connection arrives on ----
 *
 * The kernel knows a receive queue's packet processing context by a number
 * (its NAPI id) and tells it for every socket (SO_INCOMING_NAPI_ID). The
 * numbers of our queues are asked for once over netlink ("netdev" family,
 * queue-get), after the workers registered their areas: registering restarts
 * the queue. The constants are spelled out because the header that has them
 * (linux/netdev.h, Linux 6.8) is often older than the kernel. */
#define ZCRX_NETDEV_CMD_QUEUE_GET 10
#define ZCRX_NETDEV_A_QUEUE_ID 1
#define ZCRX_NETDEV_A_QUEUE_IFINDEX 2
#define ZCRX_NETDEV_A_QUEUE_TYPE 3
#define ZCRX_NETDEV_A_QUEUE_NAPI_ID 4

struct zcrx_nl_req {
    struct nlmsghdr n;
    struct genlmsghdr g;
    char attrs[128];
};

static void zcrx_nl_put(struct zcrx_nl_req *req, int type, const void *data, int len) {
    struct nlattr *a = (struct nlattr *)((char *)req + NLMSG_ALIGN(req->n.nlmsg_len));
    a->nla_type = type;
    a->nla_len = NLA_HDRLEN + len;
    memcpy((char *)a + NLA_HDRLEN, data, len);
    req->n.nlmsg_len = NLMSG_ALIGN(req->n.nlmsg_len) + NLA_ALIGN(a->nla_len);
}

/* Send one request, read the answer; returns the attribute 'want' of it as
 * an unsigned number (of 2 or 4 bytes), or -1. */
static long zcrx_nl_ask(int fd, struct zcrx_nl_req *req, int want) {
    char resp[4096];
    struct sockaddr_nl kernel;
    memset(&kernel, 0, sizeof(kernel));
    kernel.nl_family = AF_NETLINK;
    if (sendto(fd, req, req->n.nlmsg_len, 0, (struct sockaddr *)&kernel, sizeof(kernel)) < 0) {
        return -1;
    }
    ssize_t got = recv(fd, resp, sizeof(resp), 0);
    struct nlmsghdr *h = (struct nlmsghdr *)resp;
    if (got < (ssize_t)NLMSG_HDRLEN || !NLMSG_OK(h, (size_t)got) || h->nlmsg_type == NLMSG_ERROR) {
        return -1;
    }
    char *p = (char *)NLMSG_DATA(h) + GENL_HDRLEN;
    char *end = (char *)h + h->nlmsg_len;
    while (p + NLA_HDRLEN <= end) {
        struct nlattr *a = (struct nlattr *)p;
        if (a->nla_len < NLA_HDRLEN || p + a->nla_len > end) {
            break;
        }
        if ((a->nla_type & NLA_TYPE_MASK) == want) {
            if (a->nla_len == NLA_HDRLEN + 2) {
                uint16_t v;
                memcpy(&v, p + NLA_HDRLEN, 2);
                return v;
            } else if (a->nla_len == NLA_HDRLEN + 4) {
                uint32_t v;
                memcpy(&v, p + NLA_HDRLEN, 4);
                return v;
            }
            return -1;
        }
        p += NLA_ALIGN(a->nla_len);
    }
    return -1;
}

/* The NAPI id of every worker's queue into LIBEVENT_THREAD.napi_id; returns
 * false if the kernel would not say. */
static bool zcrx_learn_napi_ids(void) {
    struct zcrx_nl_req req;
    struct timeval tv = {.tv_sec = 2, .tv_usec = 0};
    bool ok = true;
    int fd = socket(AF_NETLINK, SOCK_RAW | SOCK_CLOEXEC, NETLINK_GENERIC);
    if (fd < 0) {
        return false;
    }
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    memset(&req, 0, sizeof(req));
    req.n.nlmsg_len = NLMSG_LENGTH(GENL_HDRLEN);
    req.n.nlmsg_type = GENL_ID_CTRL;
    req.n.nlmsg_flags = NLM_F_REQUEST;
    req.g.cmd = CTRL_CMD_GETFAMILY;
    req.g.version = 1;
    zcrx_nl_put(&req, CTRL_ATTR_FAMILY_NAME, "netdev", 7);
    long family = zcrx_nl_ask(fd, &req, CTRL_ATTR_FAMILY_ID);
    for (int i = 0; ok && i < settings.num_threads; i++) {
        uint32_t v;
        if (family <= 0) {
            ok = false;
            break;
        }
        memset(&req, 0, sizeof(req));
        req.n.nlmsg_len = NLMSG_LENGTH(GENL_HDRLEN);
        req.n.nlmsg_type = (uint16_t)family;
        req.n.nlmsg_flags = NLM_F_REQUEST;
        req.n.nlmsg_seq = i + 1;
        req.g.cmd = ZCRX_NETDEV_CMD_QUEUE_GET;
        req.g.version = 1;
        v = threads[i].zcrx_ifindex;
        zcrx_nl_put(&req, ZCRX_NETDEV_A_QUEUE_IFINDEX, &v, 4);
        v = 0; /* a receive queue */
        zcrx_nl_put(&req, ZCRX_NETDEV_A_QUEUE_TYPE, &v, 4);
        v = threads[i].zcrx_rxq;
        zcrx_nl_put(&req, ZCRX_NETDEV_A_QUEUE_ID, &v, 4);
        long id = zcrx_nl_ask(fd, &req, ZCRX_NETDEV_A_QUEUE_NAPI_ID);
        if (id <= 0) {
            ok = false;
        }
        threads[i].napi_id = id > 0 ? (int)id : 0;
    }
    close(fd);
    return ok;
}

/* With zero-copy receive a connection belongs to the worker whose queue it
 * arrives on: only that worker's ring can read the area the queue fills.
 * Connections from anywhere else (loopback, another card) carry a NAPI id
 * that is none of ours, or none; they go round and their data is copied. */
static LIBEVENT_THREAD *select_thread_by_zcrx_queue(int sfd) {
    int napi_id = 0;
    socklen_t len = sizeof(napi_id);
    if (getsockopt(sfd, SOL_SOCKET, SO_INCOMING_NAPI_ID, &napi_id, &len) == 0 && napi_id > 0) {
        for (int i = 0; i < settings.num_threads; i++) {
            if (threads[i].napi_id == napi_id) {
                return threads + i;
            }
        }
    }
    STATS_LOCK();
    stats.round_robin_fallback++;
    STATS_UNLOCK();
    return select_thread_round_robin();
}

static int io_uring_roundup_pow2(int v) {
    int r = 1;
    while (r < v) r <<= 1;
    return r;
}

/* Called by the worker thread itself, before it serves anything. */
static void memcached_thread_io_uring_init(LIBEVENT_THREAD *me) {
    int ret;
    struct io_uring_params p;

    me->ring = calloc(1, sizeof(struct io_uring));
    me->io_iovs = calloc(IO_URING_IOV_ARENA, sizeof(struct iovec));
    if (me->ring == NULL || me->io_iovs == NULL) {
        fprintf(stderr, "Failed to allocate io_uring state\n");
        exit(EXIT_FAILURE);
    }
    me->io_iov_used = 0;
    me->io_nquiet = 0;
    me->io_quiet_cap = 256;
    me->io_quiet = calloc(me->io_quiet_cap, sizeof(struct io_quiet_ent));
    me->io_settle_armed = false;
    if (me->io_quiet == NULL) {
        fprintf(stderr, "Failed to allocate io_uring state\n");
        exit(EXIT_FAILURE);
    }

    /* DEFER_TASKRUN: completions are only processed when this thread asks
     * for them in io_uring_enter(), not at arbitrary points of its syscalls.
     * The CQ is sized so a full batch of sends and recvs cannot overflow it. */
    int depth = settings.io_uring_depth;
    const char *zcrx_spec = settings.io_uring_zcrx;
    for (;;) {
        memset(&p, 0, sizeof(p));
        p.flags = IORING_SETUP_SINGLE_ISSUER | IORING_SETUP_DEFER_TASKRUN |
                  IORING_SETUP_SUBMIT_ALL | IORING_SETUP_CQSIZE;
        p.cq_entries = depth * 4;
        if (zcrx_spec != NULL) {
            /* Zero-copy receive needs the large completion format and posts
             * a completion per packet fragment: 64 kB arrive as 45 or more. */
            p.flags |= IORING_SETUP_CQE32;
            p.cq_entries = depth * 32;
        }
        ret = io_uring_queue_init_params(depth, me->ring, &p);
        if (ret == -EINVAL) {
            /* kernel older than 6.1 */
            memset(&p, 0, sizeof(p));
            p.flags = IORING_SETUP_COOP_TASKRUN | IORING_SETUP_SUBMIT_ALL | IORING_SETUP_CQSIZE;
            p.cq_entries = depth * 4;
            ret = io_uring_queue_init_params(depth, me->ring, &p);
        }
        if (ret == -EINVAL) {
            ret = io_uring_queue_init(depth, me->ring, 0);
        }
        /* The memory of a ring counts against the user's RLIMIT_MEMLOCK
         * (about 130 kB at the default depth, and 8 MB is a common limit for
         * all of a user's processes together). A smaller ring only means
         * submitting more often when very many connections are busy. */
        if (ret != -ENOMEM || depth <= 64) {
            break;
        }
        depth /= 4;
    }
    if (ret < 0) {
        fprintf(stderr, "Failed to initialize io_uring: %s%s\n", strerror(-ret),
                ret == -ENOMEM ? " (ring memory counts against RLIMIT_MEMLOCK, see ulimit -l)" : "");
        exit(EXIT_FAILURE);
    }
    if (depth != settings.io_uring_depth && settings.verbose > 0) {
        fprintf(stderr, "Thread %d: io_uring depth lowered to %d to fit RLIMIT_MEMLOCK\n",
                me->thread_baseid, depth);
    }
    /* saves the fd lookup on every io_uring_enter() */
    io_uring_register_ring_fd(me->ring);
    me->io_quiet_ok = thread_io_uring_probe_quiet_send(me->ring);
    /* Off unless asked for: on the loopback tests they were written for,
     * quiet sends lost to reaping the send completions at every load level
     * (see IO_URING_QUIET_MAX_BATCH). Kept for trying on a real network.
     * MEMCACHED_IO_URING_QUIET=1 uses them always, =2 while not busy. */
    me->io_quiet_mode = 0;
    if (getenv("MEMCACHED_IO_URING_QUIET") != NULL) {
        me->io_quiet_mode = atoi(getenv("MEMCACHED_IO_URING_QUIET"));
    }
    me->zcrx_on = false;
    me->zcrx_frags = me->zcrx_bytes = 0;
    me->zcrx_stats = NULL;
    me->zcrx_free_frags = NULL;
    me->zcrx_ready = NULL;
    me->zcrx_nready = me->zcrx_ready_cap = 0;
    me->zcrx_event_fired = false;
    me->zcrx_alloc_fail = me->zcrx_pauses = 0;
    me->zcrx_queued = 0;
    me->zcrx_queued_high = INT_MAX;
    me->zcrx_frag_cap = IO_RX_FRAG_CAP;
    memset(me->zcrx_hist, 0, sizeof(me->zcrx_hist));
    if (zcrx_spec != NULL) {
        thread_io_uring_zcrx_setup(me, zcrx_spec);
    }
    me->rx_multishot = false;
    /* Experimental: zero-copy sends for responses of at least this many
     * bytes, see conn_io_uring_queue_send(). Off unless asked for. */
    me->io_zc_min = 0;
    me->io_zc_sends = me->io_zc_notifs = me->io_zc_copied = 0;
    if (getenv("MEMCACHED_IO_URING_ZC") != NULL || zcrx_spec != NULL) {
        static bool report_registered = false;
        pthread_mutex_lock(&init_lock);
        if (!report_registered) {
            report_registered = true;
            atexit(thread_io_uring_zc_report);
        }
        pthread_mutex_unlock(&init_lock);
    }
    if (getenv("MEMCACHED_IO_URING_ZC") != NULL) {
        struct io_uring_probe *probe = io_uring_get_probe_ring(me->ring);
        if (probe != NULL && io_uring_opcode_supported(probe, IORING_OP_SENDMSG_ZC)) {
            me->io_zc_min = atol(getenv("MEMCACHED_IO_URING_ZC"));
            if (me->io_zc_min < 0) me->io_zc_min = 0;
        }
        if (probe != NULL) io_uring_free_probe(probe);
    }

    /* Provided buffers: the kernel picks one when data arrives, so idle
     * connections hold no read buffer. */
    me->buf_ring = NULL;
    me->io_uring_buf_count = settings.io_uring_buf_count;
    me->io_uring_bgid = 0;
    me->buf_selected = 0;
    me->buf_recycled = 0;
    {
        size_t buf_size = IO_URING_REGISTERED_BUFFER_SIZE;
        size_t total_mem = (size_t)me->io_uring_buf_count * buf_size;
        int ring_entries = io_uring_roundup_pow2(me->io_uring_buf_count);
        size_t ring_size = (ring_entries * sizeof(struct io_uring_buf));
        void *ring_mem = NULL;
        struct io_uring_buf_reg reg;

        me->io_uring_buf_mem = NULL;
        /* Try huge pages for large io_uring buffer allocations */
        if (settings.use_hugepages && total_mem >= HUGEPAGE_SIZE_2MB) {
            unsigned int flags = HUGEPAGE_FLAG_PREFAULT |
                                 HUGEPAGE_FLAG_MLOCK |
                                 HUGEPAGE_FLAG_THP_FALLBACK |
                                 HUGEPAGE_FLAG_MALLOC_FALLBACK;
            me->io_uring_buf_mem = hugepage_alloc(total_mem, flags, NULL);
        }
        if (me->io_uring_buf_mem == NULL) {
            if (posix_memalign((void **)&me->io_uring_buf_mem, 4096, total_mem) != 0) {
                me->io_uring_buf_mem = NULL;
            }
        }
        if (posix_memalign(&ring_mem, 4096, ring_size) != 0) {
            ring_mem = NULL;
        }
        if (!me->io_uring_buf_mem || !ring_mem) {
            fprintf(stderr, "Failed to allocate io_uring buffer memory (%zu bytes)\n", total_mem);
            exit(EXIT_FAILURE);
        }
        memset(ring_mem, 0, ring_size);

        ret = -EINVAL;
#ifdef IOU_PBUF_RING_DMA
        /* Kernels with the DMA offload patches take the data region along
         * with the descriptor ring. */
        memset(&reg, 0, sizeof(reg));
        reg.ring_addr    = (unsigned long)ring_mem;
        reg.ring_entries = ring_entries;
        reg.bgid         = me->io_uring_bgid;
        reg.flags        = IOU_PBUF_RING_DMA;
        reg.resv[0]      = (unsigned long)me->io_uring_buf_mem;
        reg.resv[1]      = total_mem;
        ret = io_uring_register_buf_ring(me->ring, &reg, 0);
#endif
        if (ret) {
            memset(&reg, 0, sizeof(reg));
            reg.ring_addr    = (unsigned long)ring_mem;
            reg.ring_entries = ring_entries;
            reg.bgid         = me->io_uring_bgid;
            ret = io_uring_register_buf_ring(me->ring, &reg, 0);
        }
        if (ret) {
            /* Not fatal: connections then wait for readiness through the
             * ring and read with read(2). */
            fprintf(stderr, "Thread %d: no io_uring provided buffers (%s), using poll and read\n",
                    me->thread_baseid, strerror(-ret));
            free(ring_mem);
            /* the data area may be a huge page mapping; it is small and this
             * only happens on kernels before 5.19, so it is left in place */
            me->io_uring_buf_mem = NULL;
        } else {
            me->buf_ring = (struct io_uring_buf_ring *)ring_mem;
            me->io_uring_buf_mask = io_uring_buf_ring_mask(ring_entries);
            for (int i = 0; i < me->io_uring_buf_count; i++) {
                io_uring_buf_ring_add(me->buf_ring, me->io_uring_buf_mem + (i * buf_size),
                                      buf_size, i, me->io_uring_buf_mask, i);
            }
            io_uring_buf_ring_advance(me->buf_ring, me->io_uring_buf_count);
            if (settings.verbose > 0) {
                fprintf(stderr, "Thread %d: provided buffer ring with %d buffers of %zu bytes\n",
                        me->thread_baseid, me->io_uring_buf_count, buf_size);
            }
        }
    }

    /* Experimental: one receive per connection that stays armed and hands
     * over provided buffers as they fill, see conn_io_uring_arm_recv_zc(). */
    me->rx_multishot = !me->zcrx_on && me->buf_ring != NULL &&
                       getenv("MEMCACHED_IO_URING_MULTISHOT") != NULL &&
                       atoi(getenv("MEMCACHED_IO_URING_MULTISHOT")) != 0;
    if (me->rx_multishot) {
        /* here a waiting fragment is a provided buffer */
        me->zcrx_queued_high = settings.io_uring_buf_count / 4;
    }

    /* Register the preallocated slab memory as a fixed buffer for DMA offload.
     * This enables IORING_OP_READ_FIXED to use DMA when reading data directly
     * into memcached items (e.g., value data).
     */
    me->fixed_bufs_registered = false;
#ifdef IOU_PBUF_RING_DMA
    {
        void *slab_base = slabs_get_mem_base();
        size_t slab_size = slabs_get_mem_limit();

        if (slab_base && slab_size > 0) {
            struct iovec iov = {
                .iov_base = slab_base,
                .iov_len = slab_size,
            };
            ret = io_uring_register_buffers(me->ring, &iov, 1);
            if (ret < 0) {
                fprintf(stderr, "Thread %d: Failed to register fixed buffers: %s\n",
                        me->thread_baseid, strerror(-ret));
            } else {
                me->fixed_bufs_registered = true;
                if (settings.verbose > 0) {
                    fprintf(stderr, "Thread %d: Registered slab memory as fixed buffer (%p, %zu bytes)\n",
                            me->thread_baseid, slab_base, slab_size);
                }
            }
        }
    }
#endif
}

/*
 * Initializes the thread subsystem, creating various worker threads.
 *
 * nthreads  Number of worker event handler threads to spawn
 */
void memcached_thread_init(int nthreads, void *arg) {
    int         i;
    int         power;

    for (i = 0; i < POWER_LARGEST; i++) {
        pthread_mutex_init(&lru_locks[i], NULL);
    }
    pthread_mutex_init(&worker_hang_lock, NULL);

    pthread_mutex_init(&init_lock, NULL);
    pthread_cond_init(&init_cond, NULL);

    /* Want a wide lock table, but don't waste memory */
    if (nthreads < 3) {
        power = 10;
    } else if (nthreads < 4) {
        power = 11;
    } else if (nthreads < 5) {
        power = 12;
    } else if (nthreads <= 10) {
        power = 13;
    } else if (nthreads <= 20) {
        power = 14;
    } else {
        /* 32k buckets. just under the hashpower default. */
        power = 15;
    }

    if (power >= hashpower) {
        fprintf(stderr, "Hash table power size (%d) cannot be equal to or less than item lock table (%d)\n", hashpower, power);
        fprintf(stderr, "Item lock table grows with `-t N` (worker threadcount)\n");
        fprintf(stderr, "Hash table grows with `-o hashpower=N` \n");
        exit(1);
    }

    item_lock_count = hashsize(power);
    item_lock_hashpower = power;

    item_locks = calloc(item_lock_count, sizeof(pthread_mutex_t));
    if (! item_locks) {
        perror("Can't allocate item locks");
        exit(1);
    }
    for (i = 0; i < item_lock_count; i++) {
        pthread_mutex_init(&item_locks[i], NULL);
    }

    threads = calloc(nthreads, sizeof(LIBEVENT_THREAD));
    if (! threads) {
        perror("Can't allocate thread descriptors");
        exit(1);
    }

    for (i = 0; i < nthreads; i++) {
        memcached_thread_notify_init(&threads[i].n);
        memcached_thread_notify_init(&threads[i].ion);
#ifdef EXTSTORE
        threads[i].storage = arg;
#endif
        threads[i].thread_baseid = i;
        setup_thread(&threads[i]);
        /* Reserve three fds for the libevent base, and two for the pipe */
        stats_state.reserved_fds += 5;
        if (settings.use_io_uring) {
            stats_state.reserved_fds += 1; // io_uring ring fd
        }
    }

    /* Create threads after we've done all the libevent setup. */
    for (i = 0; i < nthreads; i++) {
        create_worker(worker_libevent, &threads[i]);
    }

    /* Wait for all the threads to set themselves up before returning. */
    pthread_mutex_lock(&init_lock);
    wait_for_thread_registration(nthreads);
    pthread_mutex_unlock(&init_lock);

    if (settings.use_io_uring && settings.io_uring_zcrx != NULL && !threads[0].zcrx_nodev) {
        /* Zero-copy receive on a network card: connections have to reach
         * the worker that owns their queue. With one worker there is
         * nothing to choose. */
        if (zcrx_learn_napi_ids()) {
            zcrx_by_queue = true;
            if (settings.verbose > 0) {
                for (i = 0; i < nthreads; i++) {
                    fprintf(stderr, "Thread %d: receive queue %u has NAPI id %d\n",
                            i, threads[i].zcrx_rxq, threads[i].napi_id);
                }
            }
        } else if (nthreads > 1) {
            fprintf(stderr, "io_uring_zcrx: the kernel does not tell which receive queue is which (netlink "
                            "\"netdev\" family, queue-get): connections cannot be matched to workers\n");
            exit(EXIT_FAILURE);
        }
    }
}

