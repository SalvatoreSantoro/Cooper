# Cooper

Cooper is a simple implementation of a message broker, the project was built as a programming exercise in C about coroutines, nonblocking I/O and events oriented programming.  
Cooper is entirely written from scratch and since it uses x86-64 assembly and Linux specific system calls (epoll)
isn't portable on other architectures and OSs.  
The assembly part (swtch.s) is the context switch implementation that enables cooperative scheduling needed
to use coroutines.  
Cooper supports multiple topics that Publishers can use to send messages to Subscribers and implements its own little Application Level protocol to manage this.  
The fundamental idea behind structuring a Server architecture in this way is that Client's related I/O operations can be seen as different tasks doing reading and writing operations on different sockets.  
Each task will read/write as much as it can until ordered from the OS to be blocked to wait.  
At that point the task can yield the execution to a scheduler that would execute some other tasks that are ready to run, essentially creating an I/O multiplexing mechanism in which the thread of execution tries to squeeze all the possible I/O operations that it can without ever blocking wasting time on a particular socket.


![Cooper](doc/cooper.png)


# Design Principles
- The core design of Cooper won't change in future since it's built to be self-contained and essential, implementing tricky features in as few lines of code as possible.
- Cooper is a single thread application that effectively manages multiple consumers and multiple producers in a concurrent way, so the main focus in the implementation is given to correct Coroutines state management with particular attention to their scheduling and how they use and release resources, implemented with extensive use of reference counting technique.
- Hard limits on resources usage are capped with macros to simplify dynamic resources management but still they can be tuned to experiment with performance and memory footprint.
- The message broker provides no delivery guarantees and may drop messages under congestion, the only guarantee is that Subscribers will always see messages in a monotonically increasing order of reception for the topics to which they are subscribed.


# Application Level Protocol

The application protocol of Cooper is essential but functional, its packets structure is depicted in the image.

The protocol has these features:

- Checksum field computed as the sum of all the bytes content of a packet

- 4 types of packets:
    - **PUBLISH** used by clients to publish a message on a topic and by Cooper to send messages to subscribers, it's the only type of packet which also has payload_size and payload fields.
    - **SUBSCRIBE** used by clients to subscribe to a topic
    - **ACK** response to  a **SUBSCRIBE** request to signal the correct processing of the request
    - **ERROR** response to a **SUBSCRIBE** request if the client reached the maximum number of registered topics or if the checksum parameter isn't correct

    Each packet type is refered to the topic specified with the "topic_id" field
- Since the protocol is TCP based the messages are length-prefixed serialized and Cooper can decide to drop a connection with a Client if the whole message content isn't delivered in a certain time interval (in order to avoid to wait indefinitely for the complete delivery of a message) Cooper can also drop the connection if the checksum of any packet delivered isn't correct because it could represent the loss of the correct packets framing
- Packets must be serialized and deserialized in little-endian

- A Client can act both as a Publisher or a Subscriber, the only thing to keep in mind is that a Client that is already registered to some topics won't immediately receive the "ACK/ERROR" response to a new **SUBSCRIBE** request since Cooper can also deliver messages from registered topic before responding to the new request.

![Protocol](doc/protocol.png)

# Clients, Coroutines, Messages and their Life-Time Management

Three types of Coroutines are used in Cooper:
- **coro_server** scheduled when initializing the system, it accepts new client connections and create a **coro_rd** and **coro_wrt** coroutines for each Client
- **coro_rd** that manages reading operations on the socket assigned to a Client
- **coro_wrt** that manages writing operations on the socket assigned to a Client

All the coroutines are in the **READY** state when created and are scheduled on the scheduler queue.
They can also change state and end up in a waiting state.  
In particular:
- **coro_server** can only go in the "WAIT_EPOLL" state when waiting for read events to be reported on the server socket (the read in this case represent the ability to accept a new connection).
- **coro_rd** can go in the "WAIT_EPOLL" state when waiting for read events to be reported on the Client socket and can also go on the "WAIT" state when waiting the corresponding **coro_wrt** associated to the same Client to respond with an "ACK/ERROR" to a received **SUBSCRIBE** message (effectively making the system able to elaborate only one **SUBSCRIBE** request at a time for each Client).
- **coro_wrt** can go in the "WAIT_EPOLL" state when waiting for write events to be reported on the Client socket and can also go on the "WAIT" state when waiting in a waiting queue associated to one of the subscribed Topics to get a new message.

Each time a Coroutine "wake" from a WAIT state is rescheduled on the scheduler queue.  
If there is an error (only for the Clients Coroutine since if there is an error on the server Coroutine the system just crashes) the Coroutine goes in the **QUIT** state to signal to the scheduler or the waiting queue in which the Coroutine is that it doesn't need to be executed/rescheduled but just be deallocated.

From a life-time point of view Coroutines and Clients are inextricably linked, each reference to a Coroutine (Coro struct) or to a Client (Client struct) is in fact managed with the same "refcnt" variable,  
also if there is an error on a coroutine (say **coro_rd**) also the other one (say **coro_wrt**) need to quit.  


# ABI details and Reference Counting

Since a Client is effectively managed through its file descriptor value inside the system, until the "refcnt" value associated to a Client goes to 0 the file descriptor associated to a "dead" socket isn't closed, in this way the Kernel can't reuse the same file descriptor value for a new incoming connection.  
This is crucial because otherwise the system could interpret "stale" references to data structures associated to an old Client (for example a Coroutine in a waiting queue that isn't already deallocated but just in the **QUIT** state), as data structures associated to a new Client.

Messages are also ref-counted, since multiple subscribers could read the same message, so when a publisher task overwrites a message in a topic queue, the overwritten reference is freed only when the last subscriber consumes the message and the refcnt reaches 0.

To avoid erroneous management of recnt values, every time a coroutine is using a message (for example reading a message from a socket in a **coro_rd** or writing a message on a socket in a **coro_wrt**) since the read and write operations aren't "atomic" but divided in multiple operations among which the client could crash (for a timer expiring or a dropped connection) the reference to the used messages are placed in "Client" struct, so they can be easily released when calling "cooper_remove_client" in the moment of closing a connection.

Since System-V x86-64 ABI assumes stack aligned to 16 BEFORE a "call" instruction, from the point of view of the "called" function the stack is 8 byte aligned ("call" pushes return address on stack)
so the "ret" instruction used in "swtch_in" function (to implement the context switch) will effectively "consume"
the return address from the stack (address of coro_rd and coro_wrt to start, placed on coroutine stack keeping an alignment of 16 bytes) mimicing a stack state of 8 bytes alignment like a "call" instruction.
