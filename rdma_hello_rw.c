/*
 * rdma_hello_rw — RoCEv2 Hello World (RDMA Read/Write 版)
 *
 * 使用 raw libibverbs API，通过 RDMA Read/Write 直接读写对端内存。
 * 相比 Send/Recv，RDMA Read/Write 不需要对端 CPU 参与数据面操作
 * （不消耗对端 RQ，真正意义上的零拷贝）。
 *
 * 控制面（TCP）:  交换 QP 连接信息 + MR 信息（addr, rkey）
 * 数据面（RDMA）: 先 RDMA Write 发送消息，再 RDMA Read 读取回复
 *
 * Server:  rdma_hello_rw -s [-p port]
 * Client:  rdma_hello_rw -c <ip> [-p port]
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <errno.h>
#include <arpa/inet.h>
#include <sys/socket.h>
#include <netdb.h>
#include <infiniband/verbs.h>

#define MSG_SIZE      64
#define DEFAULT_PORT  18515
#define TCP_BACKLOG   1

/*
 * 通过 TCP 交换的连接信息。
 *
 * 相比 Send/Recv 版，addr 和 rkey 是新增字段，
 * 用于告诉对端本端 MR 的地址和权限密钥，对端据此发起 RDMA Read/Write。
 */
struct qp_info {
    uint16_t      lid;       /* InfiniBand LID，RoCE 下填 0 */
    uint32_t      qpn;       /* QP Number */
    uint32_t      psn;       /* Packet Sequence Number */
    union ibv_gid gid;       /* Global ID，RoCEv2 用 index 1 */
    uint64_t      buf_addr;  /* MR 起始虚拟地址，对端 RDMA 访问的目（源）标 */
    uint32_t      rkey;      /* Remote key，对端访问本端 MR 所需的权限密钥 */
};

/*
 * RDMA 本地资源。
 *
 * buf 是唯一的数据缓冲区：Server 用它暴露给客户端读写，
 * Client 用它做 RDMA Read 的本地接收区。
 */
struct rdma_res {
    struct ibv_context *ctx;
    struct ibv_pd      *pd;
    struct ibv_cq      *cq;
    struct ibv_qp      *qp;
    struct ibv_mr      *mr;
    char                buf[MSG_SIZE];
};

/* ---- 辅助函数: TCP 收发连接信息 ---- */

static int tcp_listen(int port)
{
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) { perror("socket"); return -1; }

    int opt = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    struct sockaddr_in addr = {
        .sin_family = AF_INET,
        .sin_port   = htons(port),
        .sin_addr   = { .s_addr = htonl(INADDR_ANY) },
    };
    if (bind(fd, (struct sockaddr *)&addr, sizeof(addr))) { perror("bind"); close(fd); return -1; }
    if (listen(fd, TCP_BACKLOG)) { perror("listen"); close(fd); return -1; }
    return fd;
}

static int tcp_accept(int listen_fd)
{
    struct sockaddr_in peer;
    socklen_t len = sizeof(peer);
    int fd = accept(listen_fd, (struct sockaddr *)&peer, &len);
    if (fd < 0) { perror("accept"); return -1; }
    char ip[64];
    inet_ntop(AF_INET, &peer.sin_addr, ip, sizeof(ip));
    printf("  tcp: client from %s:%d\n", ip, ntohs(peer.sin_port));
    return fd;
}

static int tcp_connect(const char *ip, int port)
{
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) { perror("socket"); return -1; }

    struct sockaddr_in addr = {
        .sin_family = AF_INET,
        .sin_port   = htons(port),
    };
    inet_pton(AF_INET, ip, &addr.sin_addr);

    if (connect(fd, (struct sockaddr *)&addr, sizeof(addr))) { perror("connect"); close(fd); return -1; }
    return fd;
}

static int tcp_exchange(int fd, struct qp_info *local, struct qp_info *peer)
{
    if (write(fd, local, sizeof(*local)) != sizeof(*local)) { perror("write"); return -1; }
    if (read(fd, peer, sizeof(*peer)) != sizeof(*peer))     { perror("read");  return -1; }
    return 0;
}

/* TCP 信号：用于 RDMA 操作完成后的带外同步 */
static int tcp_signal(int fd, char c)
{
    return write(fd, &c, 1) == 1 ? 0 : -1;
}

static int tcp_wait(int fd, char expected)
{
    char c;
    if (read(fd, &c, 1) != 1) return -1;
    if (c != expected) {
        fprintf(stderr, "unexpected TCP signal: '%c' (expected '%c')\n", c, expected);
        return -1;
    }
    return 0;
}

/* ---- RDMA 资源管理 ---- */

static int open_rxe_device(struct ibv_context **ctx)
{
    int num;
    struct ibv_device **devs = ibv_get_device_list(&num);
    if (!devs) { perror("ibv_get_device_list"); return -1; }

    struct ibv_context *c = NULL;
    for (int i = 0; i < num; i++) {
        c = ibv_open_device(devs[i]);
        if (c) {
            printf("  device: %s\n", ibv_get_device_name(devs[i]));
            break;
        }
    }
    ibv_free_device_list(devs);
    if (!c) { fprintf(stderr, "no RDMA device found\n"); return -1; }
    *ctx = c;
    return 0;
}

static struct rdma_res *res_alloc(int is_server)
{
    struct rdma_res *r = calloc(1, sizeof(*r));
    if (!r) return NULL;

    if (open_rxe_device(&r->ctx)) goto err;

    r->pd = ibv_alloc_pd(r->ctx);
    if (!r->pd) { perror("ibv_alloc_pd"); goto err_ctx; }

    r->cq = ibv_create_cq(r->ctx, 16, NULL, NULL, 0);
    if (!r->cq) { perror("ibv_create_cq"); goto err_pd; }

    /*
     * Server 端内存需要暴露给对端做 RDMA Write 和 Read：
     *   REMOTE_WRITE — 允许客户端 RDMA Write 写入本端内存
     *   REMOTE_READ  — 允许客户端 RDMA Read 读取本端内存
     * Client 端只需 LOCAL_WRITE（RDMA Read 的目标缓冲区）。
     */
    int mr_flags = IBV_ACCESS_LOCAL_WRITE;
    if (is_server)
        mr_flags |= IBV_ACCESS_REMOTE_WRITE | IBV_ACCESS_REMOTE_READ;

    r->mr = ibv_reg_mr(r->pd, r->buf, MSG_SIZE, mr_flags);
    if (!r->mr) { perror("ibv_reg_mr"); goto err_cq; }

    return r;

err_cq:  ibv_destroy_cq(r->cq);
err_pd:  ibv_dealloc_pd(r->pd);
err_ctx: ibv_close_device(r->ctx);
err:     free(r);
    return NULL;
}

static void res_free(struct rdma_res *r)
{
    if (!r) return;
    if (r->qp) ibv_destroy_qp(r->qp);
    if (r->mr) ibv_dereg_mr(r->mr);
    if (r->cq) ibv_destroy_cq(r->cq);
    if (r->pd) ibv_dealloc_pd(r->pd);
    if (r->ctx) ibv_close_device(r->ctx);
    free(r);
}

static int create_qp(struct rdma_res *r)
{
    struct ibv_qp_init_attr attr = {
        .send_cq = r->cq,
        .recv_cq = r->cq,
        .cap = { .max_send_wr = 8, .max_recv_wr = 8,
                 .max_send_sge = 1, .max_recv_sge = 1 },
        .qp_type = IBV_QPT_RC,
    };
    r->qp = ibv_create_qp(r->pd, &attr);
    if (!r->qp) { perror("ibv_create_qp"); return -1; }
    return 0;
}

/* ---- RDMA 操作 ----
 *
 * 注意：RDMA Read/Write 不需要 post_recv，数据直接在 QP 的 SQ 上
 * 通过 RDMA 协议到达对端内存，对端 CPU 完全无感知。
 * 完成事件只在发起端（Initiator）的 CQ 上产生。
 */

/*
 * 提交一个 RDMA Write WR。
 *
 * 将本端 DMA 缓冲区的内容直接写入对端内存（由 remote_addr + rkey 指定）。
 * 对端 CPU 不会被中断，数据"静默"地出现在对端内存中。
 */
static int post_write(struct rdma_res *r, uint64_t remote_addr, uint32_t rkey)
{
    struct ibv_sge sge = {
        .addr   = (uintptr_t)r->buf,
        .length = MSG_SIZE,
        .lkey   = r->mr->lkey,
    };
    struct ibv_send_wr wr = {
        .wr_id      = 1,
        .opcode     = IBV_WR_RDMA_WRITE,
        .send_flags = IBV_SEND_SIGNALED,
        .sg_list    = &sge,
        .num_sge    = 1,
    };
    wr.wr.rdma.remote_addr = remote_addr;
    wr.wr.rdma.rkey        = rkey;

    struct ibv_send_wr *bad;
    return ibv_post_send(r->qp, &wr, &bad);
}

/*
 * 提交一个 RDMA Read WR。
 *
 * 从对端内存（由 remote_addr + rkey 指定）读取数据到本端 DMA 缓冲区。
 * 对端 CPU 完全无感知。
 */
static int post_read(struct rdma_res *r, uint64_t remote_addr, uint32_t rkey)
{
    struct ibv_sge sge = {
        .addr   = (uintptr_t)r->buf,
        .length = MSG_SIZE,
        .lkey   = r->mr->lkey,
    };
    struct ibv_send_wr wr = {
        .wr_id      = 2,
        .opcode     = IBV_WR_RDMA_READ,
        .send_flags = IBV_SEND_SIGNALED,
        .sg_list    = &sge,
        .num_sge    = 1,
    };
    wr.wr.rdma.remote_addr = remote_addr;
    wr.wr.rdma.rkey        = rkey;

    struct ibv_send_wr *bad;
    return ibv_post_send(r->qp, &wr, &bad);
}

static int wait_cq(struct rdma_res *r)
{
    struct ibv_wc wc;
    for (int i = 0; i < 1000; i++) {
        int n = ibv_poll_cq(r->cq, 1, &wc);
        if (n > 0) {
            if (wc.status == IBV_WC_SUCCESS) return 0;
            fprintf(stderr, "WC error %d: %s\n",
                    wc.status, ibv_wc_status_str(wc.status));
            return -1;
        }
        usleep(2000);
    }
    fprintf(stderr, "CQ poll timeout\n");
    return -1;
}

/* ---- QP 状态机 ---- */

static int qp_transition_init(struct ibv_qp *qp, uint8_t port)
{
    /*
     * RESET → INIT：Server 端需要允许对端 RDMA Write 和 Read 本端内存，
     * 因此 qp_access_flags 包含 REMOTE_WRITE 和 REMOTE_READ（与 MR 权限一致）。
     */
    struct ibv_qp_attr attr = {
        .qp_state        = IBV_QPS_INIT,
        .pkey_index      = 0,
        .port_num        = port,
        .qp_access_flags = IBV_ACCESS_LOCAL_WRITE
                         | IBV_ACCESS_REMOTE_WRITE
                         | IBV_ACCESS_REMOTE_READ,
    };
    return ibv_modify_qp(qp, &attr,
        IBV_QP_STATE | IBV_QP_PKEY_INDEX | IBV_QP_PORT | IBV_QP_ACCESS_FLAGS);
}

static int qp_transition_rtr(struct ibv_qp *qp, uint8_t port,
                             uint32_t dest_qpn, uint32_t psn,
                             union ibv_gid *gid)
{
    struct ibv_qp_attr attr = {
        .qp_state           = IBV_QPS_RTR,
        .path_mtu           = IBV_MTU_1024,
        .dest_qp_num        = dest_qpn,
        .rq_psn             = psn,
        .max_dest_rd_atomic = 1,
        .min_rnr_timer      = 12,
        .ah_attr = {
            .is_global     = 1,
            .port_num      = port,
            .sl            = 0,
            .src_path_bits = 0,
        },
    };
    memcpy(&attr.ah_attr.grh.dgid, gid, sizeof(*gid));
    attr.ah_attr.grh.sgid_index = 1;
    attr.ah_attr.grh.hop_limit  = 1;
    attr.ah_attr.grh.traffic_class = 0;

    return ibv_modify_qp(qp, &attr,
        IBV_QP_STATE | IBV_QP_AV | IBV_QP_PATH_MTU | IBV_QP_DEST_QPN |
        IBV_QP_RQ_PSN | IBV_QP_MAX_DEST_RD_ATOMIC | IBV_QP_MIN_RNR_TIMER);
}

static int qp_transition_rts(struct ibv_qp *qp, uint32_t psn)
{
    struct ibv_qp_attr attr = {
        .qp_state      = IBV_QPS_RTS,
        .timeout       = 14,
        .retry_cnt     = 7,
        .rnr_retry     = 7,
        .sq_psn        = psn,
        .max_rd_atomic = 1,
    };
    return ibv_modify_qp(qp, &attr,
        IBV_QP_STATE | IBV_QP_TIMEOUT | IBV_QP_RETRY_CNT |
        IBV_QP_RNR_RETRY | IBV_QP_SQ_PSN | IBV_QP_MAX_QP_RD_ATOMIC);
}

/* ---- Server 端流程 ----
 *
 *  1. 打开 RDMA 设备，分配 PD/CQ/MR（REMOTE_WRITE | REMOTE_READ）
 *  2. 创建 QP，读取 GID，生成 PSN
 *  3. TCP listen 等待客户端
 *  4. 通过 TCP 交换 qp_info（含 buf_addr + rkey）
 *  5. QP 状态迁移: RESET → INIT → RTR → RTS
 *  6. 等待 TCP 信号（客户端 RDMA Write 完成）
 *  7. 打印本端 buf（已被客户端通过 RDMA Write 写入）
 *  8. 写入回复到本端 buf
 *  9. TCP 发送 "R" 信号，通知客户端可以 RDMA Read
 * 10. 等待 TCP 断开
 */

static int run_server(int port)
{
    struct rdma_res *res = NULL;
    struct qp_info local, peer;
    uint8_t port_num = 1;
    int tcp_fd = -1, accept_fd = -1;
    int ret = 1;

    printf("server: opening RDMA device...\n");
    res = res_alloc(1);
    if (!res) return 1;

    if (create_qp(res)) goto out;

    if (ibv_query_gid(res->ctx, port_num, 1, &local.gid)) { perror("ibv_query_gid"); goto out; }

    local.lid      = 0;
    local.qpn      = res->qp->qp_num;
    local.psn      = rand() & 0xffffff;
    local.buf_addr = (uintptr_t)res->buf;
    local.rkey     = res->mr->rkey;

    printf("server: buf_addr=%p rkey=0x%x\n", (void *)local.buf_addr, local.rkey);

    printf("server: waiting for TCP connection on port %d...\n", port);
    tcp_fd = tcp_listen(port);
    if (tcp_fd < 0) goto out;

    accept_fd = tcp_accept(tcp_fd);
    if (accept_fd < 0) goto out;

    /* 交换 QP + MR 信息 */
    printf("server: exchanging QP/MR info...\n");
    if (tcp_exchange(accept_fd, &local, &peer)) goto out;
    printf("  local QPN: %u, peer QPN: %u\n", local.qpn, peer.qpn);

    /* QP 状态迁移 */
    if (qp_transition_init(res->qp, port_num)) { fprintf(stderr, "INIT failed\n"); goto out; }
    if (qp_transition_rtr(res->qp, port_num, peer.qpn, peer.psn, &peer.gid))
        { fprintf(stderr, "RTR failed\n"); goto out; }
    if (qp_transition_rts(res->qp, local.psn))
        { fprintf(stderr, "RTS failed\n"); goto out; }
    printf("server: QP connected\n");

    /*
     * 等待客户端完成 RDMA Write。
     * 注意：这里不需要 post_recv，RDMA Write 直接写入本端 MR 注册的内存。
     * TCP 信号用于客户端告知"Write 已完成"。
     */
    printf("server: waiting for RDMA write...\n");
    if (tcp_wait(accept_fd, 'W')) goto out;
    printf("server: received via RDMA write: %s\n", res->buf);

    /* 写入回复，等客户端通过 RDMA Read 来读取 */
    strncpy(res->buf, "Hello from server!", MSG_SIZE - 1);
    res->buf[MSG_SIZE - 1] = '\0';

    /* 通知客户端可以 RDMA Read */
    if (tcp_signal(accept_fd, 'R')) goto out;

    /* 等待客户端断开 */
    tcp_wait(accept_fd, 'D');
    printf("server: done\n");

    ret = 0;
out:
    if (accept_fd >= 0) close(accept_fd);
    if (tcp_fd >= 0) close(tcp_fd);
    res_free(res);
    return ret;
}

/* ---- Client 端流程 ----
 *
 *  1. 打开 RDMA 设备，分配 PD/CQ/MR（仅 LOCAL_WRITE）
 *  2. 创建 QP，读取 GID，生成 PSN
 *  3. TCP 连接服务器
 *  4. 通过 TCP 交换 qp_info（获取 server 的 buf_addr + rkey）
 *  5. QP 状态迁移: RESET → INIT → RTR → RTS
 *  6. 拷贝 "Hello from client!" 到本端 buf
 *  7. RDMA Write 到 server 的 buf（使用 server 的 addr + rkey）
 *  8. 等待 CQ 完成
 *  9. TCP 发送 "W" 信号通知 server
 * 10. 等待 TCP "R" 信号（server 已准备好回复）
 * 11. RDMA Read 从 server 的 buf 读取到本端 buf
 * 12. 等待 CQ 完成
 * 13. 打印本端 buf（含读取到的回复）
 */

static int run_client(const char *ip, int port)
{
    struct rdma_res *res = NULL;
    struct qp_info local, peer;
    uint8_t port_num = 1;
    int tcp_fd = -1;
    int ret = 1;

    printf("client: opening RDMA device...\n");
    res = res_alloc(0);
    if (!res) return 1;

    if (create_qp(res)) goto out;

    if (ibv_query_gid(res->ctx, port_num, 1, &local.gid)) { perror("ibv_query_gid"); goto out; }

    local.lid      = 0;
    local.qpn      = res->qp->qp_num;
    local.psn      = rand() & 0xffffff;
    local.buf_addr = (uintptr_t)res->buf;
    local.rkey     = res->mr->rkey;

    printf("client: buf_addr=%p rkey=0x%x\n", (void *)local.buf_addr, local.rkey);

    printf("client: connecting to %s:%d...\n", ip, port);
    tcp_fd = tcp_connect(ip, port);
    if (tcp_fd < 0) goto out;

    /* 交换 QP + MR 信息 */
    printf("client: exchanging QP/MR info...\n");
    if (tcp_exchange(tcp_fd, &local, &peer)) goto out;
    printf("  local QPN: %u, peer QPN: %u\n", local.qpn, peer.qpn);
    printf("  peer buf_addr=%p rkey=0x%x\n", (void *)peer.buf_addr, peer.rkey);

    if (qp_transition_init(res->qp, port_num)) { fprintf(stderr, "INIT failed\n"); goto out; }
    if (qp_transition_rtr(res->qp, port_num, peer.qpn, peer.psn, &peer.gid))
        { fprintf(stderr, "RTR failed\n"); goto out; }
    if (qp_transition_rts(res->qp, local.psn))
        { fprintf(stderr, "RTS failed\n"); goto out; }
    printf("client: QP connected\n");

    /* ---- RDMA Write: 向 server 内存写消息 ---- */
    strncpy(res->buf, "Hello from client!", MSG_SIZE - 1);
    res->buf[MSG_SIZE - 1] = '\0';

    printf("client: RDMA writing to server...\n");
    if (post_write(res, peer.buf_addr, peer.rkey)) { fprintf(stderr, "post_write failed\n"); goto out; }
    if (wait_cq(res)) goto out;
    printf("client: RDMA write completed\n");

    /* 通知 server 数据已写入 */
    if (tcp_signal(tcp_fd, 'W')) goto out;

    /* ---- RDMA Read: 从 server 内存读取回复 ---- */
    printf("client: waiting for RDMA read signal...\n");
    if (tcp_wait(tcp_fd, 'R')) goto out;

    printf("client: RDMA reading from server...\n");
    if (post_read(res, peer.buf_addr, peer.rkey)) { fprintf(stderr, "post_read failed\n"); goto out; }
    if (wait_cq(res)) goto out;
    printf("client: RDMA read completed\n");

    printf("client: received via RDMA read: %s\n", res->buf);

    /* 通知 server 断开 */
    tcp_signal(tcp_fd, 'D');

    ret = 0;
out:
    if (tcp_fd >= 0) close(tcp_fd);
    res_free(res);
    return ret;
}

/* ---- Main ---- */

int main(int argc, char *argv[])
{
    int  port = DEFAULT_PORT;
    char *server_ip = NULL;
    int  opt;

    while ((opt = getopt(argc, argv, "sc:p:")) != -1) {
        switch (opt) {
        case 's': break;
        case 'c': server_ip = optarg; break;
        case 'p': port = atoi(optarg); break;
        default:
            fprintf(stderr, "Usage: %s -s [-p port] | -c <ip> [-p port]\n", argv[0]);
            return 1;
        }
    }

    if (server_ip)
        return run_client(server_ip, port);
    return run_server(port);
}
