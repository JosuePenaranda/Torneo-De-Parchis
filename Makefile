CC      = gcc
CFLAGS  = -Wall -Wextra -g -pthread
LDFLAGS = -pthread -lrt

TARGETS = servidor cliente

.PHONY: all clean run

all: $(TARGETS)

servidor: servidor.c
	$(CC) $(CFLAGS) -o servidor servidor.c $(LDFLAGS)

cliente: cliente.c
	$(CC) $(CFLAGS) -o cliente cliente.c $(LDFLAGS)

run: all
	./servidor

clean:
	rm -f $(TARGETS)
	-ipcrm -M 0x1234 2>/dev/null || true
	-ipcrm -Q 0x5678 2>/dev/null || true
