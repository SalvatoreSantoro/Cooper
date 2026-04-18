#define _GNU_SOURCE
#include "protocol.h"
#include <arpa/inet.h>
#include <assert.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <time.h>
#include <unistd.h>

/* DEFS */

#define MAX_FD 512u
// each FD can have at most 2 tasks associated the
#define MAX_COROS (MAX_FD * 2)
#define MAX_COROS_MASK (MAX_COROS - 1)
#define MAX_TOPICS 256u
#define MAX_WAIT_Q_SZ 32u
#define NUM_UINT64 4
#define CL_BLK 128u
#define CL_BLK_SHFT __builtin_ctz(CL_BLK) // evaluate the number of trailing zeros
#define INIT_REG_SZ 2u
#define INIT_BLK_NUM 2u
#define INIT_WAIT_Q 4u
#define STACK_SIZE 8192u * 2
#define DEF_PORT 1234
#define MSG_SZ 65536u
#define RING_SZ 1024u
#define RING_MASK (RING_SZ - 1)
#define MAX_REG_TOPICS 16u
#define MAX_TASK_SCHED 10
// milliseconds to wait before dropping connection
#define CLIENT_TIM_MS 1000
#define HEAP_TIM_SZ (MAX_COROS)

#define tp_to_ms(tp) ((uint64_t)(tp.tv_sec) * 1000ULL + (uint64_t)(tp.tv_nsec) / 1000000ULL)

static_assert((STACK_SIZE & (15)) == 0, "Stack size MUST be 16 bytes aligned");
static_assert((CL_BLK & (CL_BLK - 1)) == 0, "CL_BLK need to be a power of 2");
static_assert((RING_SZ & (RING_SZ - 1)) == 0, "RING_SZ need to be a power of 2");
static_assert((MAX_COROS & (MAX_COROS - 1)) == 0, "MAX_COROS need to be a power of 2");
static_assert((64 * NUM_UINT64) == MAX_TOPICS, "Wrong number of uint64_t variables for bitsets based on max topics value");

#define crash(msg)   \
    do {             \
        perror(msg); \
        exit(1);     \
    } while (0)

/* TYPES */

// x86-64 System-V ABI
typedef struct {
    uint64_t rbx;
    uint64_t rsp;
    uint64_t rbp;
    uint64_t r12;
    uint64_t r13;
    uint64_t r14;
    uint64_t r15;
    uint64_t xmm8;
    uint64_t xmm9;
    uint64_t xmm10;
    uint64_t xmm11;
    uint64_t xmm12;
    uint64_t xmm13;
    uint64_t xmm14;
    uint64_t xmm15;
    uint64_t rflags;
    // used to pass Client associated to context
    uint64_t rdi;
} Ctx;

typedef void (*exp_cb)(void*);

typedef struct {
    uint64_t timestamp;
    exp_cb fn;
    void* arg;
} Tim_Handle;

typedef struct {
    size_t last;
    Tim_Handle hdls[HEAP_TIM_SZ];
} Tim_Heap;

enum coro_state {
    READY = 0,
    WAIT_EPOLL = 1,
    WAIT = 2,
    QUIT = 3,
};

typedef struct Client Client;

typedef struct {
    byte stack[STACK_SIZE] __attribute__((aligned(16)));
    Ctx ctx;
    enum coro_state state;
    // owner pointer to manage refcounts in ready/wait queues
    Client* c;
} Coro;

typedef struct {
    // monotonic increasing id using from subscribers to avoid to read stale data
    // incremented by the publishers
    // assuming to receive 1 bilion message per second (huge random number)
    // this would overflow in about 35096 years...
    // basically not even thinking about managing overflow
    uint64_t id;
    uint32_t refcnt;
    uint16_t checksum;
    uint16_t sz;
    byte data[];
} Message;

typedef struct {
    uint8_t topic;
    size_t tail;
    uint64_t last_id;
} Sub_Handle;

struct Client {
    int fd;
    int refcnt;
    // timestamp used to check the last time a task waited
    uint64_t last_wait;
    Coro rd;
    Coro wrt;
    // messages to read and to write, placed here to easily free memory
    // in case of failure of the coroutine (peer disconnects, timers timeout and so on...)
    Message* rd_msg;
    Message* wrt_msg;
    // to keep track how many sub_handlers allocated
    unsigned int sub_hdls_idx;
    Sub_Handle sub_hdls[MAX_REG_TOPICS];
    // passed from coro_rd to coro_wrt to respond to the subscribe requests
    Cooper_Hdr hdr_resp;
};

typedef struct {
    size_t fill;
    size_t sz;
    Coro** coros;
} Wait_Queue;

typedef struct {
    Message* ring[RING_SZ];
    // subcribers that are waiting on a particular message position
    Wait_Queue queues[RING_SZ];
    // next position for publishing
    // (overrides can free still usable messages enforcing a lossy design)
    size_t head;
    int subs;
} Topic;

typedef struct {
    Ctx* sched_ctx;
    // all the tasks to schedule, they aren't always READY
    // because they could get be killed before having a chance to run
    // so we're doing a sort of deferred cleaning at the time of scheduling
    // head and tail pointer are just monotonic and not "wrapped" around to create the
    // ring buffer policy, that's because we're assuming that they will "never" overflow
    uint64_t sched_head;
    uint64_t sched_tail;
    Coro* sched_ring[MAX_COROS];
    // timing "source of truth" to centralize all the calls to clock_gettime in the scheduler loop
    uint64_t now;
} Scheduler;

typedef struct {
    Client** c;
    size_t c_sz;
    int epfd; // epoll fd
    int sfd;
    Tim_Heap heap;
} Cooper;

typedef void (*coro_fn)(Client* c);

/* DECLARATIONS */
extern void(swtch_in)(Ctx* old, Ctx* new);

// zeroed out by default since static
static Cooper cooper;
static Topic tpcs[MAX_TOPICS];
static Scheduler sched;

// COOPER

void cooper_init(void);
void cooper_run(void);
int cooper_add_client(int fd, coro_fn rd_fn, coro_fn wrt_fn, enum EPOLL_EVENTS epoll_ev);
void cooper_remove_client(Client* c);

// SCHEDULER

void sched_init(Ctx* ctx);
void sched_add(Coro* coro);
Coro* sched_get(void);
void wait_epoll(Coro* coro);
void wait_(Coro* coro);
void wait_q_init(Wait_Queue* q);
void wait_q_append(Wait_Queue* q, Coro* coro);
void wait_q_flush(Wait_Queue* q);

// CLIENT

// just prepares the zeroed out memory area without initializing anything except fd
Client* client_alloc(int fd);
void client_release(Client** c_ptr);

// CORO

void coro_init(Coro* coro, coro_fn fn, Client* c);
void coro_rd(Client* c);
void coro_wrt(Client* c);
void coro_server(Client* c);
void coro_quit(Client* c);

// MEM

static inline void* safe_malloc(size_t sz);
#define mmalloc safe_malloc
#define mfree free

// MESSAGE

static inline Message* message_alloc(size_t sz);
static inline void message_release(Message** m_ptr);

// TOPIC

void topic_init(Topic* t);
void topic_add_msg(Topic* t, Message* m);
Message* topic_get_msg(Topic* t, uint64_t pos);
void topic_unsub(Topic* t);

// TCP

int tcp_listen(void);
int tcp_accept(Client* c);
void tcp_read(Client* c, byte* buf, size_t nbytes);
void tcp_write(Client* c, byte* buf, size_t nbytes);

// TIMERS

// private
static inline void tim_heap_swap(Tim_Handle* hdl1, Tim_Handle* hdl2);
void tim_heap_push(Tim_Heap* heap, Tim_Handle* hdl);
// retuns 0 on ok and -1 if empty
int tim_heap_pop(Tim_Heap* heap, Tim_Handle* tim);
// configure timer (milliseconds granularity)
void tim_init(Tim_Handle* hdl, uint64_t milliseconds, exp_cb cb, void* arg);
// returns actual time in milliseconds
uint64_t get_now(void);
void tim_cb_quit(void* client);

// CHECKSUM

void checksum_add(uint16_t* cs, byte* data, size_t sz)
{
    unsigned long sum = *cs;
    for (size_t i = 0; i < sz; i++)
        sum += data[i];

    *cs = sum & 0xFFFF; // modulo 2**16
}

/* Implementations */

// COOPER

void cooper_init(void)
{
    int epfd;

    epfd = epoll_create(MAX_FD);
    if (epfd == -1)
        crash("epoll_create");

    cooper.epfd = epfd;
    cooper.c_sz = INIT_BLK_NUM;
    cooper.c = calloc(cooper.c_sz, sizeof(*cooper.c));
    if (cooper.c == NULL)
        crash("calloc");

    // prepare client area (used to keep the ctx of the scheduler)
    // we're using the epoll fd since we're sure it won't be assigned to any real IO event
    Client* c = client_alloc(epfd);

    // we keep a pointer to this context to ease of use
    // we'll never deallocate it so it's fine to reference it everywhere in the code
    // (rd or wrt ctx doesn't make difference)
    sched_init(&c->rd.ctx);

    cooper.sfd = tcp_listen();

    for (uint32_t i = 0; i < MAX_TOPICS; i++) {
        topic_init(&tpcs[i]);
    }

    if (cooper_add_client(cooper.sfd, coro_server, NULL, EPOLLIN) == -1)
        crash("error on tcp listen socket add client.");
}

void cooper_run()
{
    int epfd = cooper.epfd;
    size_t blk_pos;
    size_t ptr_pos;
    int ret;
    int fd;
    Client* c;
    Coro* coro;
    // start without waiting
    int wait;
    int task_counter;
    Tim_Handle tim;

    struct epoll_event events[MAX_FD];

    // scheduler
    while (1) {
        // reset task counter
        task_counter = 0;
        // update time to
        // manage timers

        sched.now = get_now();

        while (1) {
            ret = tim_heap_pop(&cooper.heap, &tim);
            // empty
            if (ret == -1) {
                // reset epoll waiting
                wait = -1;
                break;
            }
            if (tim.timestamp > sched.now) {
                wait = tim.timestamp - sched.now;

                tim_heap_push(&cooper.heap, &tim);
                break;
            }
            c = (Client*)tim.arg;
            // expiring the timer also releases
            // the client reference
            client_release(&c);
            tim.fn(tim.arg);
        }

        ret = epoll_wait(epfd, events, MAX_FD, wait);
        if (ret == -1 && errno != EINTR)
            crash("epoll_wait");

        // loop on all the epoll events
        for (int i = 0; i < ret; i++) {
            // get the fd
            fd = events[i].data.fd;
            blk_pos = fd & (CL_BLK - 1);
            ptr_pos = fd >> (CL_BLK_SHFT);
            // get the event handler
            c = &cooper.c[ptr_pos][blk_pos];

            // check errors
            if (events[i].events & (EPOLLERR | EPOLLHUP)) {
                if (fd == cooper.sfd)
                    crash("EPOLLERR/EPOLLHUP on server socket");
                fprintf(stderr, "EPOLLERR/EPOLLHUP on peer socket: %d, continuing...\n", fd);
                cooper_remove_client(c);
                continue;
            }

            // schedule the coroutine if it was waiting for this exact event
            if ((events[i].events & EPOLLOUT) && (c->wrt.state == WAIT_EPOLL))
                sched_add(&c->wrt);
            if ((events[i].events & EPOLLIN) && (c->rd.state == WAIT_EPOLL))
                sched_add(&c->rd);
        }

        // schedule next coroutine
        do {
            task_counter++;
            coro = sched_get();
            if (coro != NULL)
                swtch_in(sched.sched_ctx, &coro->ctx);
        } while ((coro != NULL) && (task_counter < MAX_TASK_SCHED));
    }
}

int cooper_add_client(int fd, coro_fn rd_fn, coro_fn wrt_fn, enum EPOLL_EVENTS epoll_ev)
{
    // in reality for now we wont just IN and OUT events
    assert((epoll_ev & EPOLLIN) || (epoll_ev & EPOLLOUT));

    // Edge Triggered events
    struct epoll_event event = {
        .events = epoll_ev | EPOLLET,
        .data.fd = fd,
    };

    if (epoll_ctl(cooper.epfd, EPOLL_CTL_ADD, fd, &event) == -1)
        return -1;

    // prepare zeroed memory area
    Client* c = client_alloc(fd);

    // STACK IS ALIGNED TO 16 bytes
    // System-V x86-64 ABI assumes stack aligned to 16 BEFORE the "call" instruction
    // so from the point of view of the called function the stack is 8 byte aligned
    // ("call" pushes return address on stack)
    // so the "ret" instruction in "swtch_in" function will effectively "consume"
    // the address on the stack (address of rd_fn and wrt_fn) mimicing a "call"
    // into the coroutine the first time
    if (epoll_ev & EPOLLIN) {
        assert(rd_fn != NULL);
        coro_init(&c->rd, rd_fn, c);
        sched_add(&c->rd);
    }

    if (epoll_ev & EPOLLOUT) {
        assert(wrt_fn != NULL);
        coro_init(&c->wrt, wrt_fn, c);
        sched_add(&c->wrt);
    }

    return 0;
}

void cooper_remove_client(Client* c)
{
    uint8_t topic_id;
    // clean the reading and writing buffers
    message_release(&c->rd_msg);
    message_release(&c->wrt_msg);

    // clean the coroutines
    c->rd.state = QUIT;
    c->wrt.state = QUIT;

    // reset last wait
    c->last_wait = 0;

    // remove event
    if (epoll_ctl(cooper.epfd, EPOLL_CTL_DEL, c->fd, NULL) == -1)
        crash("epoll_ctl DEL");

    // unsub to all registered topics
    for (int i = 0; i < c->sub_hdls_idx; i++) {
        topic_id = c->sub_hdls[i].topic;
        topic_unsub(&tpcs[topic_id]);
    }

    // reset for reuse
    c->sub_hdls_idx = 0;
	memset(&c->sub_hdls, 0, sizeof(c->sub_hdls));
    memset(&c->hdr_resp, 0, sizeof(c->hdr_resp));

    // for now we keep everything allocated
    // TODO: manage memory deallocation when blocks are left empty
    // (manage memory alloc/dealloc thrashing)

    // release memory decrementing refcount
    // if some coroutines related to the client are still somewhere in some queues
    // (sched or wait) the file descriptor isn't closed so that the kernel still
    // don't reuse it
    client_release(&c);
}

// SCHEDULER

void sched_init(Ctx* ctx)
{
    sched.sched_ctx = ctx;
}

void sched_add(Coro* coro)
{
    // this should never happen since the scheduler ring
    // has a size that will fit the maximum coroutines possible
    // so no coroutine should be added when the ring is full, the
    // management of the maximum connections reached should happen way before
    // adding tasks to the scheduler
    assert((sched.sched_tail - sched.sched_head + 1) != MAX_COROS);
    // should never reference closed clients
    assert(coro->c->refcnt != 0);
    // new reference to the client
    coro->c->refcnt++;
    coro->state = READY;
    sched.sched_ring[sched.sched_tail++ & MAX_COROS_MASK] = coro;
}

Coro* sched_get(void)
{
    Coro* coro = NULL;
    // until is empty
    while (sched.sched_head != sched.sched_tail) {
        coro = sched.sched_ring[sched.sched_head++ & MAX_COROS_MASK];
        client_release(&coro->c);
        if (coro->state == READY) {
            assert(coro->c->refcnt != 0);
            return coro;
        } else {
            // waiting coros shouldn't be here
            assert(coro->state == QUIT);
            coro = NULL;
        }
    }
    return coro;
}

void wait_epoll(Coro* coro)
{
    coro->state = WAIT_EPOLL;
    swtch_in(&coro->ctx, sched.sched_ctx);
}

void wait_(Coro* coro)
{
    coro->state = WAIT;
    swtch_in(&coro->ctx, sched.sched_ctx);
}

void wait_q_init(Wait_Queue* q)
{
    q->sz = INIT_WAIT_Q;
    q->fill = 0;
    q->coros = malloc(q->sz * sizeof(q->coros[0]));
    if (q->coros == NULL)
        crash("wait q init");
}

void wait_q_append(Wait_Queue* q, Coro* coro)
{
    if (q->fill == q->sz) {
        q->sz *= 2;
        q->coros = realloc(q->coros, q->sz * sizeof(q->coros[0]));
        if (q->coros == NULL)
            crash("wait q append");
    }
    q->coros[q->fill++] = coro;
    coro->c->refcnt++;
}

void wait_q_flush(Wait_Queue* q)
{
    for (uint32_t i = 0; i < q->fill; i++) {
        // check if still waiting
        // otherwise already scheduled by another event
        // or quit
        if (q->coros[i]->state == WAIT) {
            sched_add(q->coros[i]);
        }
        client_release(&q->coros[i]->c);
    }

    q->fill = 0;
    // reset memory size
    if (q->sz >= MAX_WAIT_Q_SZ) {
        q->sz = INIT_WAIT_Q;
        q->coros = realloc(q->coros, q->sz * sizeof(q->coros[0]));
        if (q->coros == NULL)
            crash("wait q append");
    }
}

// CLIENT

Client* client_alloc(int fd)
{
    size_t blk_pos = fd & (CL_BLK - 1);
    size_t ptr_pos = fd >> (CL_BLK_SHFT);
    size_t new_sz;
    Client* c;

    // dynamically stretch pointer array
    if (ptr_pos >= cooper.c_sz) {
        new_sz = cooper.c_sz * 2;
        cooper.c = realloc(cooper.c, new_sz * sizeof(*cooper.c));
        if (cooper.c == NULL)
            crash("OOM add event");
        // reset memory
        memset(cooper.c + cooper.c_sz, 0, (new_sz - cooper.c_sz) * sizeof(*cooper.c));
        cooper.c_sz = new_sz;
    }

    // allocate block of events
    if (cooper.c[ptr_pos] == NULL) {
        cooper.c[ptr_pos] = calloc(CL_BLK, sizeof(Client));
        if (cooper.c[ptr_pos] == NULL)
            crash("OOM add event");
    }

    c = &cooper.c[ptr_pos][blk_pos];
    c->fd = fd;
    // we should never reuse the same memory area if still allocated
    // (we're trying to allocate a new Client structure using an already allocated file descriptor)
    assert(c->refcnt == 0);
    c->refcnt++;
    return c;
}

// NEVER DEALLOCATE CONTEXT
void client_release(Client** c_ptr)
{
    Client* c = *c_ptr;
	assert(c != NULL);
        assert(c->refcnt != 0);
        c->refcnt--;
        if (c->refcnt == 0) {
            // now the fd can be safely reused without
            // having dangling references
            fprintf(stderr, "%d closed\n", c->fd);
            if (close(c->fd) == -1) {
                crash("close");
            }
            // reset to avoid erroneous double release/ double free
            *c_ptr = NULL;
    }
}

// CORO

void coro_init(Coro* coro, coro_fn fn, Client* c)
{
    coro->ctx.rsp = (uint64_t)(coro->stack + STACK_SIZE - 16);
    coro->ctx.rbp = (uint64_t)(coro->stack + STACK_SIZE - 16);
    coro->ctx.rdi = (uint64_t)c;
    // assume to jump in the coroutine using a ret instruction
    memcpy(coro->stack + (STACK_SIZE - 16), &fn, 8);
    coro->c = c;
    coro->state = READY;
}

void coro_rd(Client* c)
{
    Cooper_Hdr rd_hdr;
    uint16_t payload_size;
    Topic* t;
    uint16_t checksum;
    bool found = false;

    while (1) {
        // read header
        // reset checksum variable
        checksum = 0;
        tcp_read(c, (byte*)&rd_hdr, sizeof(rd_hdr));
        checksum_add(&checksum, &rd_hdr.type, sizeof(rd_hdr.topic_id));
        checksum_add(&checksum, &rd_hdr.topic_id, sizeof(rd_hdr.topic_id));

        switch (rd_hdr.type) {
        case SUBSCRIBE:
            c->hdr_resp.topic_id = rd_hdr.topic_id;
            // wrong checksum or maximum registered topics reached
            if ((checksum != rd_hdr.checksum) || (c->sub_hdls_idx == MAX_REG_TOPICS)) {
                c->hdr_resp.type = ERROR;
            } else {
                // they should already be zeroed but just in case
                assert(c->sub_hdls[c->sub_hdls_idx].last_id == 0);
                assert(c->sub_hdls[c->sub_hdls_idx].tail == 0);
                // register the topic and prepare ACK response
                for (uint32_t i = 0; i < c->sub_hdls_idx; i++) {
                    // already sub
                    if (c->sub_hdls[i].topic == rd_hdr.topic_id) {
                        found = true;
                        break;
                    }
                }
                if (!found) {
                    c->sub_hdls[c->sub_hdls_idx++].topic = rd_hdr.topic_id;
                    tpcs[rd_hdr.topic_id].subs++;
                }
                c->hdr_resp.type = ACK;
            }
            // wait for coro_wrt to write the response
            wait_(&c->rd);
            break;
        case PUBLISH:
            tcp_read(c, (byte*)&payload_size, sizeof(payload_size));
            checksum_add(&checksum, (byte*)&payload_size, sizeof(payload_size));
            // take topic pointer
            t = &tpcs[rd_hdr.topic_id];
            c->rd_msg = message_alloc(payload_size);
            // save size
            c->rd_msg->sz = payload_size;
            tcp_read(c, c->rd_msg->data, payload_size);
            checksum_add(&checksum, c->rd_msg->data, payload_size);
            if (checksum == rd_hdr.checksum) {
                c->rd_msg->checksum = checksum;
                topic_add_msg(t, c->rd_msg);
                message_release(&c->rd_msg);
            } else {
                coro_quit(c);
            } // wrong checksum could mean the message framing is broken so quit
            break;
        }
    }
}

void coro_wrt(Client* c)
{
    Cooper_Pkt pkt = {
        .hdr.type = PUBLISH,
    };
    Topic* topic;
    size_t msg_idx;
    Message* msg;
    uint8_t t_idx;

    while (1) {
        if (c->rd.state == WAIT) {
            // send response and wakeup the read coroutine
            tcp_write(c, (byte*)&c->hdr_resp, sizeof(c->hdr_resp));
            sched_add(&c->rd);
        }
        // loop on each registered topic
        for (unsigned int i = 0; i < c->sub_hdls_idx; i++) {
            t_idx = c->sub_hdls[i].topic;
            pkt.hdr.topic_id = t_idx;
            topic = &tpcs[t_idx];

            msg_idx = c->sub_hdls[i].tail;
            msg = topic->ring[msg_idx & RING_MASK];

            // TODO: fix this "=" case used just for starting 0 values
            while ((msg != NULL) && (msg->id >= c->sub_hdls[i].last_id)) {
                // pin the message
                msg->refcnt++;
                c->wrt_msg = msg;
                c->sub_hdls[i].last_id = c->wrt_msg->id;
                c->sub_hdls[i].tail++;

                pkt.payload_size = c->wrt_msg->sz;
                pkt.hdr.checksum = c->wrt_msg->checksum;
                tcp_write(c, (byte*)&pkt, sizeof(pkt));
                tcp_write(c, c->wrt_msg->data, c->wrt_msg->sz);
                // unpin ALWAYS RELEASE wrt_msg instead of just msg in order
                // to NULL the Client wrt_msg pointer and avoid use after free problem
                message_release(&c->wrt_msg);
                // recompute for next iteration
                msg_idx = c->sub_hdls[i].tail;
                msg = topic->ring[msg_idx & RING_MASK];
            }

            // wait on this message position of this topic
            wait_q_append(&topic->queues[msg_idx & RING_MASK], &c->wrt);
        }

        // yield to scheduler
        wait_(&c->wrt);
    }
}

void coro_server(Client* c)
{
    int fd;
    while (1) {
        fd = tcp_accept(c);
        if (fd == -1) {
            fprintf(stderr, "Reached max num of connections\n");
            continue;
        }
        // register the client
        cooper_add_client(fd, coro_rd, coro_wrt, EPOLLIN | EPOLLOUT);
    }
}

void coro_quit(Client* c)
{
    // destroy client
    cooper_remove_client(c);
    // go away
    // rd or wrt ctx makes no difference, just return to the scheduler
    swtch_in(&c->rd.ctx, sched.sched_ctx);
}

// MEM

static inline void* safe_malloc(size_t sz)
{
    void* data = malloc(sz);
    if (data == NULL)
        crash("OOM on message allocation...");
    return data;
}

// MESSAGE

static inline Message* message_alloc(size_t sz)
{
    size_t total = sizeof(Message) + sz;
    Message* msg = mmalloc(total);
    memset(msg, 0, total);
    msg->refcnt = 1;
    return msg;
}

static inline void message_release(Message** m_ptr)
{
    Message* m = *m_ptr;

    if (m != NULL) {
        assert(m->refcnt != 0);
        m->refcnt--;
        if (m->refcnt == 0) {
            mfree(m);
        }
        // reset to avoid erroneous double release/ double free
        *m_ptr = NULL;
    }
}

// TOPIC

void topic_init(Topic* t)
{
    for (uint32_t i = 0; i < RING_SZ; i++) {
        wait_q_init(&t->queues[i]);
    }
}

void topic_add_msg(Topic* t, Message* m)
{
    // free message when overwriting
    message_release(&t->ring[t->head & RING_MASK]);
    // use head (monotonic index) to assign the id
    m->id = t->head;
    // apply modulo but using faster bitwise AND (power of 2 ring size)
    t->ring[t->head & RING_MASK] = m;
    // new reference after pushing in the topic's ring
    m->refcnt++;
    // wakeup waiting subscribers
    wait_q_flush(&t->queues[t->head & RING_MASK]);
    t->head++;
}

// pos will always be interpreted as RING_MASK modulo
Message* topic_get_msg(Topic* t, uint64_t pos)
{
    assert(t->ring[pos & RING_MASK] != NULL);

    Message* m = t->ring[pos & RING_MASK];
    // pin
    m->refcnt++;
    return m;
}

void topic_unsub(Topic* t)
{
    assert(t->subs > 0);
    t->subs--;
    if (t->subs == 0) {
        fprintf(stderr, "Flush of topic %p\n", t);
        for (int i = 0; i < RING_SZ; i++) {
            // release all the pointers on waiting queues
            wait_q_flush(&t->queues[i]);
        }
    }
}

// TCP (asynch interface)

// keep in mind that when calling tcp_listen, tcp_read and tcp_write
// the calling task could be scheduled out and return from the function at an arbitrary time
// so every invariant on global state need to be rechecked because the state can change in unpredictable ways when
// calling them

int tcp_listen(void)
{
    int fd;
    int yes = 1;
    struct sockaddr_in6 addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin6_family = AF_INET6;
    addr.sin6_addr = in6addr_any;
    addr.sin6_port = htons(DEF_PORT);

    fd = socket(AF_INET6, SOCK_STREAM | SOCK_NONBLOCK, 0);
    if (fd == -1)
        crash("socket");

    if (setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes)) == -1)
        crash("SO_REUSEADDR");

    if (bind(fd, (struct sockaddr*)&addr, sizeof(addr)) == -1)
        crash("bind");

    if (listen(fd, SOMAXCONN) == -1)
        crash("listen");

    return fd;
}

void tcp_read(Client* c, byte* buf, size_t nbytes)
{
    Tim_Handle tim = {
        .fn = tim_cb_quit,
        .arg = c,
    };
    ssize_t n;
    size_t to_read = nbytes;
    byte* ptr = buf;

    while (to_read != 0) {
    recv:
        n = recv(c->fd, ptr, to_read, 0);
        // EOF
        if (n == 0) {
            coro_quit(c);
        }
        if (n == -1) {
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                // Schedule a timer only if going to wait will
                // still reading the message in order to drop the connection
                // on timeout
                if (c->rd_msg != NULL) {
                    fprintf(stderr, "%d TIMER scheduled\n", c->fd);
                    tim_init(&tim, CLIENT_TIM_MS, NULL, NULL);
                    // should never happen if heap was dimensioned correctly
                    tim_heap_push(&cooper.heap, &tim);
                    // the timer has a new reference on the client (check tim_cb_quit implementation)
                    c->refcnt++;
                } else {
                    // fprintf(stderr, "%d isn't holding a message, so no timer scheduled\n", c->fd);
                }
                c->last_wait = sched.now;
                wait_epoll(&c->rd);
                goto recv;
            } else {
                coro_quit(c);
            }
        }
        to_read -= n;
        ptr += n;
    }
}

void tcp_write(Client* c, byte* buf, size_t nbytes)
{
    ssize_t n;
    size_t to_write = nbytes;
    byte* ptr = buf;

    while (to_write != 0) {
    send:
        n = send(c->fd, ptr, to_write, MSG_NOSIGNAL);
        if (n == -1) {
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                wait_epoll(&c->wrt);
                goto send;
            } else {
                coro_quit(c);
            }
        }
        to_write -= n;
        ptr += n;
    }
}

int tcp_accept(Client* c)
{
    int fd;
accept4:
    fd = accept4(c->fd, NULL, NULL, SOCK_NONBLOCK);
    if (fd == -1) {
        // yield to scheduler instead of blocking/polling
        if (errno == EAGAIN || errno == EWOULDBLOCK) {
            // wait for input event
            wait_epoll(&c->rd);
            goto accept4;
        } else
            crash("accept4 error");
    }
    // maximum connection
    if (fd >= MAX_FD) {
        close(fd);
        return -1;
    }
    return fd;
}

// TIMERS

static inline void tim_heap_swap(Tim_Handle* hdl1, Tim_Handle* hdl2)
{
    Tim_Handle tmp;
    tmp.timestamp = hdl1->timestamp;
    tmp.fn = hdl1->fn;
    tmp.arg = hdl1->arg;
    hdl1->timestamp = hdl2->timestamp;
    hdl1->fn = hdl2->fn;
    hdl1->arg = hdl2->arg;
    hdl2->timestamp = tmp.timestamp;
    hdl2->fn = tmp.fn;
    hdl2->arg = tmp.arg;
}

void tim_heap_push(Tim_Heap* heap, Tim_Handle* hdl)
{
    // Overflowing on the heap size
    assert(heap->last < HEAP_TIM_SZ);

    // insert elem
    size_t pos_father;
    size_t pos_idx = heap->last;

    heap->hdls[heap->last].timestamp = hdl->timestamp;
    heap->hdls[heap->last].fn = hdl->fn;
    heap->hdls[heap->last].arg = hdl->arg;
    heap->last++;

    // iterate untill reaching the root
    while (pos_idx != 0) {
        pos_father = (pos_idx - 1) / 2;

        if (heap->hdls[pos_father].timestamp <= heap->hdls[pos_idx].timestamp)
            break;
        else
            tim_heap_swap(&heap->hdls[pos_father], &heap->hdls[pos_idx]);

        pos_idx = pos_father;
    }
}

int tim_heap_pop(Tim_Heap* heap, Tim_Handle* tim)
{
    size_t pos_idx = 0;
    size_t pos_child_left = (pos_idx * 2) + 1;
    size_t pos_child_right = (pos_idx * 2) + 2;
    Tim_Handle* child_left;
    Tim_Handle* child_right;
    size_t min_pos;

    // empty heap
    if (heap->last == 0)
        return -1;

    if (tim != NULL) {
        tim->timestamp = heap->hdls[pos_idx].timestamp;
        tim->fn = heap->hdls[pos_idx].fn;
        tim->arg = heap->hdls[pos_idx].arg;
    }

    if (heap->last > 0) {
        heap->last--;
        tim_heap_swap(&heap->hdls[pos_idx], &heap->hdls[heap->last]);
    }

    // iterate untill the root node became a leaf (no children)
    while (1) {
        min_pos = pos_idx;

        if (pos_child_left < heap->last) {
            child_left = &heap->hdls[pos_child_left];
            if (child_left->timestamp < heap->hdls[min_pos].timestamp)
                min_pos = pos_child_left;
        }

        if (pos_child_right < heap->last) {
            child_right = &heap->hdls[pos_child_right];
            if (child_right->timestamp < heap->hdls[min_pos].timestamp)
                min_pos = pos_child_right;
        }

        if (pos_idx == min_pos)
            break;

        tim_heap_swap(&heap->hdls[pos_idx], &heap->hdls[min_pos]);

        pos_idx = min_pos;
        pos_child_left = (pos_idx * 2) + 1;
        pos_child_right = (pos_idx * 2) + 2;
    }

    return 0;
}

void tim_init(Tim_Handle* hdl, uint64_t milliseconds, exp_cb cb, void* arg)
{
    assert(hdl != NULL);

    if (cb != NULL) {
        hdl->fn = cb;
        hdl->arg = arg;
    }
    hdl->timestamp = sched.now + milliseconds;
}

uint64_t get_now(void)
{
    int ret;
    struct timespec tp;
    ret = clock_gettime(CLOCK_MONOTONIC, &tp);
    if (ret != 0)
        crash("clock_gettime");
    return tp_to_ms(tp);
}

void tim_cb_quit(void* client)
{
    Client* c = (Client*)client;
    // the client shouldn't be already released to a 0 refcount
    assert(c != NULL);
    // the time effectively expired
    // if last_wait is 0 then a timer callback already expired
    if ((c->last_wait != 0) && (sched.now > c->last_wait)) {
        fprintf(stderr, "%d TIMEOUT\n", ((Client*)client)->fd);
        cooper_remove_client(c);
    }
    // else this was a stale timer just release the reference
}

/* MAIN */

int main(void)
{
    cooper_init();
    cooper_run();
}
