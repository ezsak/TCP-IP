CC=gcc
AR=ar
CFLAGS=-Wall


libmsocket.a: msocket.o
	$(AR) rcs libmsocket.a msocket.o


initmsocket: initmsocket.o libmsocket.a
	$(CC) $(CFLAGS) -o initmsocket initmsocket.o -L. -lmsocket


user1: user1.o libmsocket.a
	$(CC) $(CFLAGS) -o user1 user1.o -L. -lmsocket


user2: user2.o libmsocket.a
	$(CC) $(CFLAGS) -o user2 user2.o -L. -lmsocket


%.o: %.c
	$(CC) $(CFLAGS) -c $<


clean:
	rm -f *.o libmsocket.a initmsocket user1 user2

.PHONY: clean
