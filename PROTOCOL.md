# Job runner protocol and report draft

## 1. Design in one diagram

```text
Client (any reachable machine)
   | TCP: one request, one reply
   v
Server (machine 1) <------ persistent TCP ------ Worker (machine 2)
   |  Job table in RAM      RUN/STOP -->            |  K slots
   |  jobs.log              <-- OUT/RESULT          |  fork /bin/sh -c
   L  out/<id>                                       L  stdout + stderr pipe
```

The worker initiates its connection and announces its capacity. The server event loop multiplexes client and worker sockets, dispatches queued jobs to available slots, and stores results.

## 2. The protocol

TCP carries space-separated frames ending with LF. Text frames fit in 4,096 bytes including LF. A command is 1–1,900 bytes encoded as lowercase hex, and each output chunk can contain up to 1,800 bytes before hex encoding. Hex prevents shell syntax and binary output from interfering with line framing.

| Sender → receiver | Frame | Meaning or reply |
|---|---|---|
| Client → server | `SUBMIT timeout priority command_hex` | Timeout in seconds, priority 0–9. Returns `OK id`. |
| Client → server | `STATUS id` | Returns `OK id state`, or the unknown-ID reply. |
| Client → server | `CANCEL id` | Returns `OK id CANCELLED`, `FINISHED id ALREADY FINISHED`, or the unknown-ID reply. A running cancellation waits for the worker result or disconnect. |
| Client → server | `FETCH id` | Returns `DATA byte_count`, an error, or the unknown-ID reply. |
| Server → client | `OK payload` | Print payload to stdout and exit 0. |
| Server → client | `UNKNOWN id UNKNOWN` | Print `id UNKNOWN` to stdout and exit 2. |
| Server → client | `FINISHED id ALREADY FINISHED` | Print payload to stdout and exit 1. |
| Server → client | `ERROR reason` | Print the reason to stderr and exit 1. For unfinished output the reason is `id NOT FINISHED`. |
| Server → client | `DATA byte_count` | After LF, send exactly that many raw bytes. Successful fetch exits 0. |
| Worker → server | `WORKER slots` | First frame on a worker connection. Slots range from 1 to 128. |
| Server → worker | `RUN id timeout command_hex` | Start the job in an available slot. |
| Server → worker | `STOP id` | Stop the job if it is active. |
| Worker → server | `OUT id chunk_hex` | Append decoded bytes to the job output. Zero or more frames precede the result. |
| Worker → server | `RESULT id state` | Final state. The server publishes output, journals the state, and releases the slot. |

Status values are `QUEUED`, `RUNNING`, `DONE exit_code`, `KILLED TIMEOUT`, `KILLED SIGNAL signal_number`, and `CANCELLED`. A failed connection before the request gives the client exit status 3.

For `FETCH`, the client prints only the body. The byte count is authoritative even when the output contains NUL bytes or no trailing newline. `read_line()` preserves bytes that arrive in the same TCP read as the header, and `fetch()` consumes those bytes before reading more.

## 6. Who owns what

| Component | Member |
|---|---|
| Worker and limits | Sevinch Pardayeva |
| Scheduler and policy, plus server concurrency | Nozima Rustamova |
| Durability and recovery | Madina Habibova |
| Protocol and client | Madina Abdurahimova |
| Operations and report, including testing and load | Madina Abdurahimova |

Team 13 leader: Madina Abdurahimova.
