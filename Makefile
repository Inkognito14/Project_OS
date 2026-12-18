CC      = gcc
CFLAGS  = -Wall -Wextra -O2 -pthread

all: server worker client

server: src/server.c src/scheduler.c src/scheduler.h src/journal.h
	$(CC) $(CFLAGS) -o server src/server.c src/scheduler.c

# When your team adds src/worker.c and src/client.c, add them to `all:`
# worker: src/worker.c
# 	$(CC) $(CFLAGS) -o worker src/worker.c
# client: src/client.c
# 	$(CC) $(CFLAGS) -o client src/client.c

worker: src/worker.c src/net.h
	$(CC) $(CFLAGS) -o worker src/worker.c

client: src/client.c src/net.h
	$(CC) $(CFLAGS) -o client src/client.c

clean:
	rm -f server worker client

.PHONY: all clean
