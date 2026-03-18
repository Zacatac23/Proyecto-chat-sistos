CC      = gcc
CFLAGS  = -Wall -Wextra -g
LIBS    = -lpthread

all: servidor cliente

servidor: servidor.c protocolo.h
	$(CC) $(CFLAGS) -o servidor servidor.c $(LIBS)

cliente: cliente.c protocolo.h
	$(CC) $(CFLAGS) -o cliente cliente.c $(LIBS)

clean:
	rm -f servidor cliente

.PHONY: all clean
