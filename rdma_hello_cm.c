/*
 * rdma_hello_cm — RoCEv2 Hello World (librdmacm 版)
 *
 * 使用 librdmacm + RDMA_PS_IB 实现 RDMA SEND/RECV 双向通信。
 * SoftRoCE 上 RDMA_PS_TCP 不可用，RDMA_PS_IB 正常工作。
 *
 * Server:  rdma_hello_cm -s -b <bind_ip> [-p port]
 * Client:  rdma_hello_cm -c <server_ip> [-p port]
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <rdma/rdma_cma.h>
#include <infiniband/verbs.h>

#define MSG_SIZE 64

struct rdma_res {
    struct ibv_pd *pd;
    struct ibv_cq *cq;
    struct ibv_mr *mr;
    char buf[MSG_SIZE];
};

/* ---- RDMA 资源管理 ---- */

static struct rdma_res *res_alloc(struct ibv_context *verbs)
{
    struct rdma_res *r = calloc(1, sizeof(*r));
    if (!r) return NULL;

    r->pd = ibv_alloc_pd(verbs);
    if (!r->pd) { perror("ibv_alloc_pd"); goto err; }

    r->cq = ibv_create_cq(verbs, 16, NULL, NULL, 0);
    if (!r->cq) { perror("ibv_create_cq"); goto err_pd; }

    r->mr = ibv_reg_mr(r->pd, r->buf, MSG_SIZE,
                        IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE);
    if (!r->mr) { perror("ibv_reg_mr"); goto err_cq; }

    return r;

err_cq:  ibv_destroy_cq(r->cq);
err_pd:  ibv_dealloc_pd(r->pd);
err:     free(r);
    return NULL;
}

static void res_free(struct rdma_res *r)
{
    if (!r) return;
    if (r->mr) ibv_dereg_mr(r->mr);
    if (r->cq) ibv_destroy_cq(r->cq);
    if (r->pd) ibv_dealloc_pd(r->pd);
    free(r);
}

/* ---- RDMA 操作 ---- */

static int post_recv(struct ibv_qp *qp, struct rdma_res *r)
{
    struct ibv_sge sge = {
        .addr   = (uintptr_t)r->buf,
        .length = MSG_SIZE,
        .lkey   = r->mr->lkey,
    };
    struct ibv_recv_wr wr = { .wr_id = 1, .sg_list = &sge, .num_sge = 1 };
    struct ibv_recv_wr *bad;
    return ibv_post_recv(qp, &wr, &bad);
}

static int post_send(struct ibv_qp *qp, struct rdma_res *r, const char *msg)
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
    return ibv_post_send(qp, &wr, &bad);
}

static int wait_cq(struct rdma_res *r)
{
    struct ibv_wc wc;
    for (int i = 0; i < 1000; i++) {
        if (ibv_poll_cq(r->cq, 1, &wc) > 0) {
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

/* ---- 分配 cm_id + 绑定 ---- */

static int setup_cm_id(struct rdma_event_channel *ec,
                       struct rdma_cm_id **id,
                       const char *bind_ip, int port)
{
    if (rdma_create_id(ec, id, NULL, RDMA_PS_IB)) {
        perror("rdma_create_id");
        return -1;
    }

    struct sockaddr_in addr = {
        .sin_family = AF_INET,
        .sin_port   = htons(port),
    };
    if (bind_ip)
        inet_pton(AF_INET, bind_ip, &addr.sin_addr);
    else
        addr.sin_addr.s_addr = htonl(INADDR_ANY);

    if (rdma_bind_addr(*id, (struct sockaddr *)&addr)) {
        perror("rdma_bind_addr");
        fprintf(stderr, "  hint: bind to a specific IP (e.g. -b 192.168.64.4)\n");
        rdma_destroy_id(*id);
        *id = NULL;
        return -1;
    }
    return 0;
}

/* ---- Server ---- */

static int run_server(const char *bind_ip, int port)
{
    struct rdma_event_channel *ec;
    struct rdma_cm_id *listen_id = NULL, *child = NULL;
    struct rdma_cm_event *ev;
    struct rdma_res *res = NULL;
    int ret = 1;

    ec = rdma_create_event_channel();
    if (!ec) { perror("rdma_create_event_channel"); return 1; }

    if (setup_cm_id(ec, &listen_id, bind_ip, port))
        goto out;

    if (rdma_listen(listen_id, 1)) { perror("rdma_listen"); goto out; }
    printf("server: listening on %s:%d (RDMA_PS_IB)\n", bind_ip, port);

    /* 等待客户端连接请求 */
    if (rdma_get_cm_event(ec, &ev)) { perror("rdma_get_cm_event"); goto out; }
    if (ev->event != RDMA_CM_EVENT_CONNECT_REQUEST) {
        fprintf(stderr, "expected CONNECT_REQUEST, got %d\n", ev->event);
        rdma_ack_cm_event(ev); goto out;
    }
    child = ev->id;
    printf("server: connection request\n");

    /* 创建 RDMA 资源 */
    res = res_alloc(child->verbs);
    if (!res) { rdma_ack_cm_event(ev); goto out; }

    struct ibv_qp_init_attr qa = {
        .send_cq = res->cq,
        .recv_cq = res->cq,
        .cap = { .max_send_wr = 8, .max_recv_wr = 8,
                 .max_send_sge = 1, .max_recv_sge = 1 },
        .qp_type = IBV_QPT_RC,
    };
    if (rdma_create_qp(child, res->pd, &qa)) {
        perror("rdma_create_qp");
        rdma_ack_cm_event(ev); goto out;
    }

    /* 准备好接收客户端消息 */
    post_recv(child->qp, res);

    struct rdma_conn_param cp = {
        .initiator_depth    = 1,
        .responder_resources = 1,
        .retry_count        = 7,
    };
    if (rdma_accept(child, &cp)) { perror("rdma_accept"); rdma_ack_cm_event(ev); goto out; }
    rdma_ack_cm_event(ev);
    printf("server: accepted\n");

    /* 等待连接建立 */
    if (rdma_get_cm_event(ec, &ev)) { perror("rdma_get_cm_event"); goto out; }
    if (ev->event != RDMA_CM_EVENT_ESTABLISHED) {
        fprintf(stderr, "expected ESTABLISHED, got %d\n", ev->event);
        rdma_ack_cm_event(ev); goto out;
    }
    rdma_ack_cm_event(ev);
    printf("server: connection established\n");

    /* 等待接收客户端消息 */
    if (wait_cq(res)) goto out;
    printf("server: received: %s\n", res->buf);

    /* 回复 */
    post_send(child->qp, res, "Hello from server!");
    if (wait_cq(res)) goto out;
    printf("server: reply sent\n");

    /* 等待断开 */
    rdma_disconnect(child);
    rdma_get_cm_event(ec, &ev);
    rdma_ack_cm_event(ev);
    printf("server: disconnected\n");
    ret = 0;

out:
    if (child) rdma_destroy_qp(child);
    res_free(res);
    if (listen_id) rdma_destroy_id(listen_id);
    rdma_destroy_event_channel(ec);
    return ret;
}

/* ---- Client ---- */

static int run_client(const char *server_ip, int port)
{
    struct rdma_event_channel *ec;
    struct rdma_cm_id *cm_id = NULL;
    struct rdma_cm_event *ev;
    struct rdma_res *res = NULL;
    int ret = 1;

    ec = rdma_create_event_channel();
    if (!ec) { perror("rdma_create_event_channel"); return 1; }

    if (rdma_create_id(ec, &cm_id, NULL, RDMA_PS_IB)) {
        perror("rdma_create_id"); goto out;
    }

    /* 地址解析 */
    struct sockaddr_in dst = {
        .sin_family = AF_INET,
        .sin_port   = htons(port),
    };
    inet_pton(AF_INET, server_ip, &dst.sin_addr);

    if (rdma_resolve_addr(cm_id, NULL, (struct sockaddr *)&dst, 2000)) {
        perror("rdma_resolve_addr"); goto out;
    }
    rdma_get_cm_event(ec, &ev); rdma_ack_cm_event(ev);
    printf("client: address resolved\n");

    /* 路由解析 */
    if (rdma_resolve_route(cm_id, 2000)) {
        perror("rdma_resolve_route"); goto out;
    }
    rdma_get_cm_event(ec, &ev); rdma_ack_cm_event(ev);
    printf("client: route resolved\n");

    /* 创建 RDMA 资源 */
    res = res_alloc(cm_id->verbs);
    if (!res) goto out;

    struct ibv_qp_init_attr qa = {
        .send_cq = res->cq,
        .recv_cq = res->cq,
        .cap = { .max_send_wr = 8, .max_recv_wr = 8,
                 .max_send_sge = 1, .max_recv_sge = 1 },
        .qp_type = IBV_QPT_RC,
    };
    if (rdma_create_qp(cm_id, res->pd, &qa)) {
        perror("rdma_create_qp"); goto out;
    }

    /* 准备好接收区再连接，服务器回复时 RECV 已就绪 */
    post_recv(cm_id->qp, res);

    /* 连接 */
    struct rdma_conn_param cp = {
        .initiator_depth    = 1,
        .responder_resources = 1,
        .retry_count        = 7,
    };
    if (rdma_connect(cm_id, &cp)) { perror("rdma_connect"); goto out; }
    printf("client: connecting...\n");

    if (rdma_get_cm_event(ec, &ev)) { perror("rdma_get_cm_event"); goto out; }
    if (ev->event != RDMA_CM_EVENT_ESTABLISHED) {
        fprintf(stderr, "connection failed, event %d\n", ev->event);
        rdma_ack_cm_event(ev); goto out;
    }
    rdma_ack_cm_event(ev);
    printf("client: connected to %s:%d\n", server_ip, port);

    /* 发送消息 */
    post_send(cm_id->qp, res, "Hello from client!");
    if (wait_cq(res)) goto out;
    printf("client: send completed\n");

    /* 等待服务器回复 */
    if (wait_cq(res)) goto out;
    printf("client: received: %s\n", res->buf);

    /* 断开 */
    rdma_disconnect(cm_id);
    rdma_get_cm_event(ec, &ev);
    rdma_ack_cm_event(ev);
    printf("client: disconnected\n");
    ret = 0;

out:
    if (cm_id) rdma_destroy_qp(cm_id);
    res_free(res);
    if (cm_id) rdma_destroy_id(cm_id);
    rdma_destroy_event_channel(ec);
    return ret;
}

/* ---- Main ---- */

int main(int argc, char *argv[])
{
    int  port = 18515;
    char *server_ip = NULL;
    char *bind_ip = NULL;
    int  opt;

    while ((opt = getopt(argc, argv, "sc:b:p:")) != -1) {
        switch (opt) {
        case 's': break;
        case 'c': server_ip = optarg; break;
        case 'b': bind_ip = optarg; break;
        case 'p': port = atoi(optarg); break;
        default:
            fprintf(stderr, "Usage:\n"
                    "  %s -s -b <bind_ip> [-p port]    (server)\n"
                    "  %s -c <server_ip> [-p port]     (client)\n",
                    argv[0], argv[0]);
            return 1;
        }
    }

    if (server_ip)
        return run_client(server_ip, port);

    if (!bind_ip) {
        fprintf(stderr, "server requires -b <bind_ip> "
                        "(e.g. -b 192.168.64.4)\n");
        return 1;
    }
    return run_server(bind_ip, port);
}
