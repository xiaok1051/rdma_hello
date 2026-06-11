/*
 * rdma_hello — RoCEv2 Hello World 测试程序
 *
 * 使用 raw libibverbs API，通过 TCP 辅助交换 QP 连接信息。
 * 不依赖 rdma_cm（SoftRoCE 上 rdma_cm 的地址绑定有局限）。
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

/* 通过 TCP 交换的 QP 连接信息 */
struct qp_info {
    uint16_t      lid;
    uint32_t      qpn;
    uint32_t      psn;
    union ibv_gid gid;
};

/* RDMA 本地资源 */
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

/* ---- QP 连接状态机 ---- */

static int qp_transition_init(struct ibv_qp *qp, uint8_t port)
{
    struct ibv_qp_attr attr = {
        .qp_state        = IBV_QPS_INIT,
        .pkey_index      = 0,
        .port_num        = port,
        .qp_access_flags = IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE,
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
    attr.ah_attr.grh.sgid_index = 1;  /* GID index 1 = RoCEv2 (IPv4) */
    attr.ah_attr.grh.hop_limit  = 1;
    attr.ah_attr.grh.traffic_class = 0;

    return ibv_modify_qp(qp, &attr,
        IBV_QP_STATE | IBV_QP_AV | IBV_QP_PATH_MTU | IBV_QP_DEST_QPN |
        IBV_QP_RQ_PSN | IBV_QP_MAX_DEST_RD_ATOMIC | IBV_QP_MIN_RNR_TIMER);
}

static int qp_transition_rts(struct ibv_qp *qp, uint32_t psn)
{
    struct ibv_qp_attr attr = {
        .qp_state        = IBV_QPS_RTS,
        .timeout         = 14,
        .retry_cnt       = 7,
        .rnr_retry       = 7,
        .sq_psn          = psn,
        .max_rd_atomic   = 1,
    };
    return ibv_modify_qp(qp, &attr,
        IBV_QP_STATE | IBV_QP_TIMEOUT | IBV_QP_RETRY_CNT |
        IBV_QP_RNR_RETRY | IBV_QP_SQ_PSN | IBV_QP_MAX_QP_RD_ATOMIC);
}

/* ---- Server ---- */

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

/* ---- Client ---- */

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
