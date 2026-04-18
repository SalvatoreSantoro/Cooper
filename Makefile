all: test
	gcc -g -W -Wall -o a.out swtch.s cooper.c

test:
	gcc -o t test.c

clean:
	rm a.out
	rm *.o
	

