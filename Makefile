CC ?= cc
CPPFLAGS += -D_GNU_SOURCE
CFLAGS ?= -O2 -Wall -Wextra -Wpedantic
TEAM ?= 13

.PHONY: all clean test FORCE
all: server worker client

server: src/server.c src/jobs.c src/jobs.h src/common.c src/common.h src/journal.h FORCE
	$(CC) $(CPPFLAGS) -DTEAM=$(TEAM) $(CFLAGS) $(LDFLAGS) -o $@ src/server.c src/jobs.c src/common.c

worker: src/worker.c src/common.c src/common.h
	$(CC) $(CPPFLAGS) $(CFLAGS) $(LDFLAGS) -o $@ src/worker.c src/common.c

client: src/client.c src/common.c src/common.h
	$(CC) $(CPPFLAGS) $(CFLAGS) $(LDFLAGS) -o $@ src/client.c src/common.c

test: all
	bash tests/check.sh

clean:
	rm -f server worker client

FORCE: