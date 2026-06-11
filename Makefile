CFLAGS = -Wall -Wextra
LDLIBS = -libverbs

ALL = rdma_hello rdma_hello_cm rdma_hello_rw

all: $(ALL)

rdma_hello: rdma_hello.c

rdma_hello_cm: rdma_hello_cm.c
	$(CC) $(CFLAGS) -o $@ $^ -libverbs -lrdmacm

rdma_hello_rw: rdma_hello_rw.c

clean:
	rm -f $(ALL)

.PHONY: all clean
