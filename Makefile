CFLAGS = -Wall -Wextra
LDLIBS = -libverbs

rdma_hello: rdma_hello.c
	$(CC) $(CFLAGS) -o $@ $^ $(LDLIBS)

clean:
	rm -f rdma_hello

.PHONY: clean
