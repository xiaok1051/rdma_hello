/*
 * rdma_hello — RoCEv2 Hello World 测试程序
 *
 * 使用 raw libibverbs API（RC 模式 Send/Recv），通过 TCP 辅助带外交互 QP 连接信息。
 * 不依赖 rdma_cm（SoftRoCE 上 rdma_cm 的地址绑定有局限）。
 *
 * 控制面（TCP）:  交换双方的 QPN、PSN、GID，用于建立 QP 连接
 * 数据面（RDMA）: 连接建立后通过 Send/Recv 收发消息
 *
 * Server:  rdma_hello -s [-p port]
 * Client:  rdma_hello -c <ip> [-p port]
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
 * 通过 TCP 交换的 QP 连接信息。
 *
 * 双方各自填充本端信息发给对端，用于 RTR 阶段的 AH（Address Handle）配置。
 * RoCEv2 不使用 LID（设为 0），靠 GID 寻址。
 */
struct qp_info {
    uint16_t      lid;   /* InfiniBand LID，RoCE 下无用，填 0 */
    uint32_t      qpn;   /* QP Number，ibv_create_qp 时分配 */
    uint32_t      psn;   /* Packet Sequence Number，起始包序号，随机初始化 */
    union ibv_gid gid;   /* Global ID，RoCEv2 使用 index 1（IPv4 格式的 GID） */
};

/*
 * RDMA 本地资源。
 *
 * 生命周期: ctx → pd → cq → mr (qp 单独创建，因为需要 pd 和 cq)
 * 释放顺序: qp → mr → cq → pd → ctx
 */
struct rdma_res {
    struct ibv_context *ctx;  /* IB 设备上下文，对应一个 RDMA 设备 */
    struct ibv_pd      *pd;   /* 保护域，内存注册和 QP 创建都需要 */
    struct ibv_cq      *cq;   /* 完成队列，poll 该队列获取 Send/Recv 完成状态 */
    struct ibv_qp      *qp;   /* 队列对，包含 SQ（发送队列）和 RQ（接收队列） */
    struct ibv_mr      *mr;   /* 内存区域，将 buf 注册到 NIC 可访问 */
    char                buf[MSG_SIZE];  /* 收发缓冲区，NIC 通过 DMA 直接读写 */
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
    /* 发送本地信息, 接收远端信息 */
    if (write(fd, local, sizeof(*local)) != sizeof(*local)) { perror("write"); return -1; }
    if (read(fd, peer, sizeof(*peer)) != sizeof(*peer))     { perror("read");  return -1; }
    return 0;
}

/* ---- RDMA 资源管理 ---- */

static int open_rxe_device(struct ibv_context **ctx)
{
    int num;
    struct ibv_device **devs = ibv_get_device_list(&num);
    if (!devs) { perror("ibv_get_device_list"); return -1; }

    /* TCP mode: open the first device that's not an hfi1 or similar */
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

static struct rdma_res *res_alloc(void)
{
    struct rdma_res *r = calloc(1, sizeof(*r));
    if (!r) return NULL;

    if (open_rxe_device(&r->ctx)) goto err;

    r->pd = ibv_alloc_pd(r->ctx);
    if (!r->pd) { perror("ibv_alloc_pd"); goto err_ctx; }

    r->cq = ibv_create_cq(r->ctx, 16, NULL, NULL, 0);
    if (!r->cq) { perror("ibv_create_cq"); goto err_pd; }

    r->mr = ibv_reg_mr(r->pd, r->buf, MSG_SIZE,
                        IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE);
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

/* ---- RDMA 操作 ---- */

/*
 * 提交一个 Recv WR（接收请求）到 QP 的接收队列（RQ）。
 *
 * 在 RC 模式下，ibv_post_recv 只是将缓冲区注册到 RQ，实际数据到达后才被填充。
 * 必须在 RTR 之前或之后调用（ibv_post_recv 不依赖 QP 状态），
 * 但保证在数据到达前已提交，否则对端的 Send 会返回 RNR 错误。
 */
static int post_recv(struct rdma_res *r)
{
    struct ibv_sge sge = {
        .addr   = (uintptr_t)r->buf,
        .length = MSG_SIZE,
        .lkey   = r->mr->lkey,
    };
    struct ibv_recv_wr wr = {
        .wr_id   = 1,
        .sg_list = &sge,
        .num_sge = 1,
    };
    struct ibv_recv_wr *bad;
    return ibv_post_recv(r->qp, &wr, &bad);
}

/*
 * 提交一个 Send WR（发送请求）到 QP 的发送队列（SQ）。
 *
 * 先将消息拷贝到 DMA 缓冲区，然后下发 Send WR。
 * IBV_SEND_SIGNALED 表示完成时会在 CQ 中产生一个完成事件，
 * 这样才能用 wait_cq 确认发送完成。
 *
 * 对于 RC QP，IBV_WR_SEND 会让对端 RQ 收到该消息（类似于 TCP 的 send）。
 */
static int post_send(struct rdma_res *r, const char *msg)
{
    strncpy(r->buf, msg, MSG_SIZE - 1);
    r->buf[MSG_SIZE - 1] = '\0';

    struct ibv_sge sge = {
        .addr   = (uintptr_t)r->buf,
        .length = MSG_SIZE,
        .lkey   = r->mr->lkey,
    };
    struct ibv_send_wr wr = {
        .wr_id      = 2,
        .opcode     = IBV_WR_SEND,
        .send_flags = IBV_SEND_SIGNALED,
        .sg_list    = &sge,
        .num_sge    = 1,
    };
    struct ibv_send_wr *bad;
    return ibv_post_send(r->qp, &wr, &bad);
}

/*
 * 轮询 CQ（完成队列），等待上一次 Send/Recv WR 完成。
 *
 * 每 2ms 轮询一次，最多等 2 秒（1000 次）。
 * RC 模式下，Send WR 完成 = 数据已从本端发出（对端 RQ 已接收）；
 * Recv WR 完成 = 数据已到达本端缓冲区。
 */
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

/*
 * QP 状态机 — INIT
 *
 * 这是 QP 的初始状态，指定 PKey、端口号、以及本端允许的访问权限。
 * 只有进入 INIT 后才能过渡到 RTR。
 */

static int qp_transition_init(struct ibv_qp *qp, uint8_t port)
{
    /*
     * RESET → INIT：配置 PKey、端口号、和对本端内存的访问权限。
     * REMOTE_WRITE 允许对端通过 RDMA write（或 Send）写入本端内存。
     */
    struct ibv_qp_attr attr = {
        .qp_state        = IBV_QPS_INIT,
        .pkey_index      = 0,
        .port_num        = port,
        .qp_access_flags = IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE,
    };
    return ibv_modify_qp(qp, &attr,
        IBV_QP_STATE | IBV_QP_PKEY_INDEX | IBV_QP_PORT | IBV_QP_ACCESS_FLAGS);
}

/*
 * QP 状态机 — RTR（Ready to Receive）
 *
 * 设置对端的 QPN、PSN、以及基于 GID 的 Address Handle（AH）。
 * AH 包含路由信息（源端口、GID、Hop Limit 等），NIC 据此封装 RoCEv2 报文。
 * 进入 RTR 后 QP 即可接收对端发来的数据。
 *
 * 关键参数：
 *   sgid_index = 1 → RoCEv2 使用 GID index 1（IPv4 格式的 GID）
 *   hop_limit  = 1 → 报文只在子网内传播，不会被路由器转发
 */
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

/*
 * QP 状态机 — RTS（Ready to Send）
 *
 * 设置重传参数和本端发端的 PSN。进入 RTS 后 QP 即可发送数据。
 * Retry/RNR 参数：指定报文丢失或远端未就绪时的重试行为。
 */
static int qp_transition_rts(struct ibv_qp *qp, uint32_t psn)
{
    struct ibv_qp_attr attr = {
        .qp_state        = IBV_QPS_RTS,
        .timeout         = 14,   /* 本地超时时间（约 4.096μs * 2^timeout） */
        .retry_cnt       = 7,    /* 报文丢失后的重试次数 */
        .rnr_retry       = 7,    /* 远端 RNR（未就绪）时的重试次数，7 = 无限 */
        .sq_psn          = psn,
        .max_rd_atomic   = 1,
    };
    return ibv_modify_qp(qp, &attr,
        IBV_QP_STATE | IBV_QP_TIMEOUT | IBV_QP_RETRY_CNT |
        IBV_QP_RNR_RETRY | IBV_QP_SQ_PSN | IBV_QP_MAX_QP_RD_ATOMIC);
}

/* ---- Server 端流程 ----
 *
 *  1. 打开 RDMA 设备，分配 PD/CQ/MR
 *  2. 创建 QP（RESET 状态）
 *  3. 读取本端 GID，生成随机 PSN
 *  4. TCP listen/accept 等待客户端连接
 *  5. 通过 TCP 交换 QPN/PSN/GID
 *  6. QP 状态迁移: RESET → INIT → RTR → RTS
 *     (INIT 后 post_recv 准备接收缓冲区)
 *  7. 等待 CQ 完成 → 收到客户端消息
 *  8. post_send 回复 → 等待 CQ 完成
 */

static int run_server(int port)
{
    struct rdma_res *res = NULL;
    struct qp_info local, peer;
    uint8_t port_num = 1;  /* IB port 1 */
    int tcp_fd = -1, accept_fd = -1;
    int ret = 1;

    printf("server: opening RDMA device...\n");
    res = res_alloc();
    if (!res) return 1;

    if (create_qp(res)) goto out;

    /* 读取本地 GID (index 1 = RoCEv2) */
    if (ibv_query_gid(res->ctx, port_num, 1, &local.gid)) { perror("ibv_query_gid"); goto out; }

    local.lid = 0;  /* RoCE uses LID 0 */
    local.qpn = res->qp->qp_num;
    local.psn = rand() & 0xffffff;

    printf("server: waiting for TCP connection on port %d...\n", port);
    tcp_fd = tcp_listen(port);
    if (tcp_fd < 0) goto out;

    accept_fd = tcp_accept(tcp_fd);
    if (accept_fd < 0) goto out;

    /* 交换 QP 信息 */
    printf("server: exchanging QP info...\n");
    if (tcp_exchange(accept_fd, &local, &peer)) goto out;
    printf("  local QPN: %u, peer QPN: %u\n", local.qpn, peer.qpn);

    /* QP 状态: INIT → RTR */
    if (qp_transition_init(res->qp, port_num)) { fprintf(stderr, "INIT failed\n"); goto out; }

    /* 准备好接收客户端消息 */
    post_recv(res);

    if (qp_transition_rtr(res->qp, port_num, peer.qpn, peer.psn, &peer.gid))
        { fprintf(stderr, "RTR failed\n"); goto out; }
    if (qp_transition_rts(res->qp, local.psn))
        { fprintf(stderr, "RTS failed\n"); goto out; }
    printf("server: QP connected\n");

    /* 等待收到客户端消息 */
    if (wait_cq(res)) goto out;
    printf("server: received: %s\n", res->buf);

    /* 回复 */
    post_send(res, "Hello from server!");
    if (wait_cq(res)) goto out;
    printf("server: reply sent\n");

    ret = 0;
out:
    if (accept_fd >= 0) close(accept_fd);
    if (tcp_fd >= 0) close(tcp_fd);
    res_free(res);
    return ret;
}

/* ---- Client 端流程 ----
 *
 *  1. 打开 RDMA 设备，分配 PD/CQ/MR
 *  2. 创建 QP（RESET 状态）
 *  3. 读取本端 GID，生成随机 PSN
 *  4. TCP connect 连接到服务器
 *  5. 通过 TCP 交换 QPN/PSN/GID
 *  6. QP 状态迁移: RESET → INIT → RTR → RTS
 *  7. post_recv 准备接收缓冲区
 *  8. post_send 发送消息 → 等待 CQ 完成
 *  9. wait_cq 等待服务器回复
 */

static int run_client(const char *ip, int port)
{
    struct rdma_res *res = NULL;
    struct qp_info local, peer;
    uint8_t port_num = 1;
    int tcp_fd = -1;
    int ret = 1;

    printf("client: opening RDMA device...\n");
    res = res_alloc();
    if (!res) return 1;

    if (create_qp(res)) goto out;

    /* 读取本地 GID (index 1 = RoCEv2) */
    if (ibv_query_gid(res->ctx, port_num, 1, &local.gid)) { perror("ibv_query_gid"); goto out; }

    local.lid = 0;
    local.qpn = res->qp->qp_num;
    local.psn = rand() & 0xffffff;

    /* TCP 连接服务器 */
    printf("client: connecting to %s:%d...\n", ip, port);
    tcp_fd = tcp_connect(ip, port);
    if (tcp_fd < 0) goto out;

    /* 交换 QP 信息 */
    printf("client: exchanging QP info...\n");
    if (tcp_exchange(tcp_fd, &local, &peer)) goto out;
    printf("  local QPN: %u, peer QPN: %u\n", local.qpn, peer.qpn);

    /* QP 状态: INIT → RTR → RTS */
    if (qp_transition_init(res->qp, port_num)) { fprintf(stderr, "INIT failed\n"); goto out; }
    if (qp_transition_rtr(res->qp, port_num, peer.qpn, peer.psn, &peer.gid))
        { fprintf(stderr, "RTR failed\n"); goto out; }
    if (qp_transition_rts(res->qp, local.psn))
        { fprintf(stderr, "RTS failed\n"); goto out; }
    printf("client: QP connected\n");

    /* 准备好接收区 */
    post_recv(res);

    /* 发送消息 */
    post_send(res, "Hello from client!");
    if (wait_cq(res)) goto out;
    printf("client: send completed\n");

    /* 等待服务器回复 */
    if (wait_cq(res)) goto out;
    printf("client: received: %s\n", res->buf);

    ret = 0;
out:
    if (tcp_fd >= 0) close(tcp_fd);
    res_free(res);
    return ret;
}

/* ---- Main ----
 *
 *  Usage:
 *    rdma_hello -s            # 启动 server（等待客户端连接）
 *    rdma_hello -c <ip>       # 启动 client（连接指定 server IP）
 *    rdma_hello -s -p 12345   # 指定端口（默认 18515）
 *
 *  注意：server + client 不能在同一台机器上运行（通过同一物理端口），
 *  因为两个 QP 会冲突。测试时请用两台机器或两个 netns。*/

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
